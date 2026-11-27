"""Command line for Plumber's pipelines.

  plumber tenants                      validate and list tenant configs
  plumber ingest <tenant>|all          load sources into <tenant>_raw (dlt)
  plumber dbt <tenant>|all [args]      run dbt for a tenant (default: build)
  plumber pipeline <tenant>|all        run the Dagster `pipeline` job and wait

What: the `plumber` command: argument parsing and printing around functions that live in the
    other modules (tenants.py, ingest.py, transform.py, orchestrate.py).
Why: one plain entry point for every pipeline task, usable without the Dagster UI. Dagster
    assets call the same functions, so the CLI and orchestration never diverge
    (docs/adr/0006-ingestion-dlt.md: "`plumber ingest` remains the plain entry point";
    docs/adr/0008-orchestration-dagster.md: "One command").
Component: tooling around dlt, dbt and Dagster; runs inside the plumber-pipelines image.
    - `tenants`, `ingest`, `dbt` run in the one-off `pipelines` compose service, which has
      warehouse credentials (WAREHOUSE_*, DBT_ENV_SECRET_WAREHOUSE_PASSWORD).
    - `pipeline` runs in the long-running dagster-code container (`docker compose exec`) and
      only talks to the Dagster webserver; the runs themselves execute in dagster-code.
Used by: pipelines/pyproject.toml `[project.scripts] plumber = "plumber.cli:main"` (creates the
    `plumber` executable); the justfile recipes `just tenants`, `just ingest <t>`,
    `just dbt <t> [args]` (`docker compose run --rm --build pipelines plumber ...`) and
    `just pipeline [t]` (`docker compose exec dagster-code plumber pipeline ...`); the default
    CMD of pipelines/Dockerfile (`plumber --help`).
Uses: plumber.tenants (load_tenants, Tenant, TenantConfigError), plumber.ingest (ingest_tenant),
    plumber.transform (dbt_command, run_dbt), plumber.orchestrate (run_pipeline, ui_url; lazy),
    env vars indirectly through those modules (PLUMBER_TENANTS_DIR, WAREHOUSE_*,
    DAGSTER_WEBSERVER_HOST/PORT, PLUMBER_DAGSTER_UI_URL).

Exit codes: 0 success, 1 a pipeline run did not succeed, 2 bad tenant config or unknown
tenant (argparse also exits 2 on bad arguments), otherwise dbt's own exit code for
`plumber dbt`.
"""

from __future__ import annotations

import argparse
import sys

from plumber.ingest import ingest_tenant
from plumber.tenants import Tenant, TenantConfigError, load_tenants
from plumber.transform import dbt_command, run_dbt


def _select(tenant_arg: str) -> list[Tenant]:
    """Resolve the `<tenant>|all` argument to validated Tenant objects.

    Loads (and so validates) every file in the tenants folder first, so a broken file fails
    the command even when another tenant is selected. An unknown id raises TenantConfigError,
    which main() turns into exit code 2.
    """
    tenants = load_tenants()
    if tenant_arg == "all":
        return list(tenants.values())
    if tenant_arg in tenants:
        return [tenants[tenant_arg]]
    raise TenantConfigError(f"unknown tenant {tenant_arg!r} (known: {', '.join(tenants)})")


def _cmd_tenants(_: argparse.Namespace) -> int:
    """`plumber tenants` / `just tenants`: validate every tenant file and list them."""
    tenants = load_tenants()
    for tenant in tenants.values():
        # Iterating a pydantic model yields (field name, value) pairs, so this lists the
        # source names (e.g. "dummy") that the tenant has configured.
        sources = [name for name, cfg in tenant.sources if cfg is not None]
        print(f"{tenant.id:<20} {tenant.name:<30} sources: {', '.join(sources) or '-'}")
    print(f"{len(tenants)} tenant(s) valid.")
    return 0


def _cmd_ingest(args: argparse.Namespace) -> int:
    """`plumber ingest` / `just ingest`: load sources into <tenant>_raw, one tenant at a time.

    Calls the same ingest_tenant() as the Dagster asset `ingest_dummy` in definitions.py, but
    directly, without Dagster. Writes to the warehouse configured by WAREHOUSE_* env vars.
    """
    for tenant in _select(args.tenant):
        results = ingest_tenant(tenant)
        if not results:
            print(f"{tenant.id}: no sources configured, skipped")
        for r in results:
            print(f"{r.tenant_id}: source {r.source} -> schema {r.dataset}")
            # `loaded` = rows written by this run; `total` = rows now in the table. Because
            # loads merge on primary keys, a rerun keeps the total unchanged.
            for table in r.totals:
                print(f"  {table:<20} loaded {r.loaded[table]:>6}   total {r.totals[table]:>6}")
    return 0


def _cmd_dbt(args: argparse.Namespace) -> int:
    """`plumber dbt` / `just dbt`: run any dbt command for one tenant (or all), stopping at
    the first failure and returning dbt's exit code."""
    for tenant in _select(args.tenant):
        # Echo the exact command (including --vars) so it can be rerun by hand.
        print(f"== {tenant.id}: {' '.join(dbt_command(tenant, args.dbt_args))}", flush=True)
        code = run_dbt(tenant, args.dbt_args)
        if code != 0:
            print(f"error: dbt failed for {tenant.id} (exit {code})", file=sys.stderr)
            return code
    return 0


def _cmd_pipeline(args: argparse.Namespace) -> int:
    """`plumber pipeline` / `just pipeline`: run the Dagster job through the real deployment
    (webserver -> queue -> daemon -> dagster-code), wait, and print one line per tenant with
    a link to the run in the Dagster UI. Returns 1 if any run failed or timed out."""
    # Imported here: loading Dagster is slow and only this command needs it.
    from dagster import DagsterRunStatus

    from plumber.orchestrate import run_pipeline, ui_url

    # _select validates the ids locally first; Dagster itself knows tenants only as the
    # partition keys built from the same files in definitions.py.
    tenant_ids = [t.id for t in _select(args.tenant)]
    runs = run_pipeline(tenant_ids, args.job, timeout_seconds=args.timeout)

    print()
    for run in runs:
        took = f"{run.seconds:.0f}s" if run.seconds else "-"
        print(f"{run.tenant_id:<20} {run.status.value:<10} {took:>6}  {ui_url(run.run_id)}")
    failed = [r for r in runs if r.status != DagsterRunStatus.SUCCESS]
    if failed:
        # run_pipeline only sets `seconds` when a run reaches a terminal status, so 0 means
        # it was still queued or running when the timeout passed.
        unfinished = [r.tenant_id for r in failed if r.seconds == 0]
        if unfinished:
            print(f"error: still running after {args.timeout}s: {', '.join(unfinished)}",
                  file=sys.stderr)
        print(f"error: {len(failed)} of {len(runs)} run(s) did not succeed", file=sys.stderr)
        return 1
    print(f"{len(runs)} run(s) succeeded.")
    return 0


def main(argv: list[str] | None = None) -> int:
    """Entry point of the `plumber` console script (pyproject.toml [project.scripts])."""
    parser = argparse.ArgumentParser(prog="plumber", description="Plumber pipeline commands.")
    sub = parser.add_subparsers(dest="command", required=True)

    # Each subcommand stores its handler in `func`; main() dispatches to it below.
    p_tenants = sub.add_parser("tenants", help="validate and list tenant configs")
    p_tenants.set_defaults(func=_cmd_tenants)

    p_ingest = sub.add_parser("ingest", help="load a tenant's sources into <tenant>_raw")
    p_ingest.add_argument("tenant", help="tenant id, or 'all'")
    p_ingest.set_defaults(func=_cmd_ingest)

    p_dbt = sub.add_parser(
        "dbt",
        help="run dbt for a tenant (default: build)",
        description="Run dbt with the tenant var set, e.g. `plumber dbt demo_alpha build -s marts`.",
    )
    p_dbt.add_argument("tenant", help="tenant id, or 'all'")
    # REMAINDER passes everything after the tenant through to dbt untouched, flags included
    # (`just dbt demo_alpha test --select marts`). Empty means `build` (transform.dbt_command).
    p_dbt.add_argument("dbt_args", nargs=argparse.REMAINDER, help="dbt command and flags")
    p_dbt.set_defaults(func=_cmd_dbt)

    p_pipeline = sub.add_parser(
        "pipeline", help="run the Dagster pipeline job for a tenant (or all) and wait"
    )
    p_pipeline.add_argument("tenant", help="tenant id, or 'all'")
    # "pipeline" is PIPELINE_JOB in definitions.py.
    p_pipeline.add_argument("--job", default="pipeline", help="Dagster job name")
    p_pipeline.add_argument("--timeout", type=float, default=900, help="seconds to wait")
    p_pipeline.set_defaults(func=_cmd_pipeline)

    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except TenantConfigError as exc:
        # Config problems (bad file, unknown tenant) print one clean line, not a traceback.
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
