"""Command line for Plumber's pipelines.

  plumber tenants                      validate and list tenant configs and sources
  plumber acquire <tenant>|all         download from providers into the private cache
  plumber ingest <tenant>|all          load enabled sources into <tenant>_bronze (dlt); for
                                       cached sources a cache-only replay (no provider call)
  plumber refresh <tenant>|all         acquire, then ingest (what Dagster runs)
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
Uses: plumber.tenants (load_tenants, Tenant, TenantConfigError), plumber.sources
    (default_registry, SourceContractError), plumber.ingest (ingest_tenant), plumber.transform
    (dbt_command, run_dbt), plumber.orchestrate and plumber.definitions (lazy, `pipeline`
    only), env vars indirectly through those modules (PLUMBER_TENANTS_DIR,
    PLUMBER_DEFAULTS_FILE, WAREHOUSE_*, DAGSTER_WEBSERVER_HOST/PORT, PLUMBER_DAGSTER_UI_URL).

With no tenants configured (an empty tenants folder), every command succeeds and says there
is nothing to do. So does `pipeline` while no source is registered and no dbt model exists.

Exit codes: 0 success (including nothing to do, a refresh guard that defers acquisition, and
acquisition gaps, complete_with_gaps, which are reported), 1 a pipeline run, acquisition
(an error, or a session that ended stopped or interrupted, e.g. at the quota reserve or an
inactive subscription; `refresh` still replays the cache first) or replay failed, 2 bad
tenant config, bad source module or unknown tenant (argparse also exits 2 on bad arguments),
otherwise dbt's own exit code for `plumber dbt`.
"""

from __future__ import annotations

import argparse
import sys

from plumber.ingest import IngestResult, acquire_tenant_source, ingest_tenant, refresh_tenant
from plumber.sources import SourceContractError, default_registry
from plumber.sources.acquire import failure, summary
from plumber.sources.cache import CacheError
from plumber.tenants import Tenant, TenantConfigError, load_tenants, tenants_dir
from plumber.transform import dbt_command, run_dbt


def _select(tenant_arg: str) -> list[Tenant]:
    """Resolve the `<tenant>|all` argument to validated Tenant objects.

    Loads (and so validates) every file in the tenants folder first, so a broken file fails
    the command even when another tenant is selected. An unknown id raises TenantConfigError,
    which main() turns into exit code 2. `all` with no tenants gives [] (nothing to do).
    """
    tenants = load_tenants()
    if tenant_arg == "all":
        if not tenants:
            print(f"no tenants configured in {tenants_dir()}; nothing to do")
        return list(tenants.values())
    if tenant_arg in tenants:
        return [tenants[tenant_arg]]
    known = ", ".join(tenants) or "none"
    raise TenantConfigError(f"unknown tenant {tenant_arg!r} (known: {known})")


def _cmd_tenants(_: argparse.Namespace) -> int:
    """`plumber tenants` / `just tenants`: validate every tenant file (merged over the platform
    defaults) and list them with their enabled sources, then the registered sources."""
    tenants = load_tenants()
    for tenant in tenants.values():
        sources = ", ".join(tenant.enabled_sources) or "-"
        print(f"{tenant.id:<20} {tenant.name:<30} {tenant.timezone:<16} sources: {sources}")
    print(f"{len(tenants)} tenant(s) valid in {tenants_dir()}.")
    registered = default_registry().names()
    print(f"registered sources: {', '.join(registered) or 'none'}")
    return 0


def _cmd_ingest(args: argparse.Namespace) -> int:
    """`plumber ingest` / `just ingest`: load enabled sources into <tenant>_bronze, one
    tenant at a time.

    Calls the same ingest_source() as the Dagster ingest assets in definitions.py, but
    directly, without Dagster. Writes to the warehouse configured by WAREHOUSE_* env vars.
    """
    failed = 0
    for tenant in _select(args.tenant):
        results = ingest_tenant(tenant, only=args.source)
        if not results:
            print(f"{tenant.id}: no sources enabled, skipped")
        for r in results:
            failed += _print_ingest(r)
    return 1 if failed else 0


def _print_ingest(r: IngestResult) -> int:
    """Print one load; returns 1 if the replay reported errors."""
    print(f"{r.tenant_id}: source {r.source} -> schema {r.dataset}")
    # `loaded` = rows written by this run; `total` = rows now in the table.
    for table in r.totals:
        print(f"  {table:<32} loaded {r.loaded[table]:>8}   total {r.totals[table]:>8}")
    if r.receipt:
        rc = r.receipt
        print(f"  replay: {rc['snapshots_valid']}/{rc['snapshots']} valid snapshots, "
              f"{rc['records']} records, {rc['payloads_distinct']} payloads, "
              f"{rc['versions']} versions {rc['version_changes']}, scopes "
              f"{rc['loaded_scopes']}/{rc['expected_scopes']} (missing {rc['missing_scopes']})")
        print(f"  receipt: {rc['receipt_path']}")
    for error in r.errors:
        print(f"error: {r.source}: {error}", file=sys.stderr)
    return 1 if r.errors else 0


def _print_acquire(tenant_id: str, source: str, receipt: dict) -> None:
    print(f"{tenant_id}: acquire {source}: {summary(receipt)}")
    for gap in receipt.get("missing", [])[:20]:
        print(f"  missing {gap['key']}: {gap['reason']}")
    # receipt["scopes"] holds counts per state; the gap list itself is receipt["missing"].
    if receipt["scopes"]["missing"] > 20:
        print(f"  ... {receipt['scopes']['missing'] - 20} more in the receipt")
    print(f"  receipt: {receipt['receipt_path']}")


def _cmd_acquire(args: argparse.Namespace) -> int:
    """`plumber acquire` / `just acquire`: download into the private cache; no warehouse."""
    failed = 0
    for tenant in _select(args.tenant):
        ran = False
        for name, config in tenant.enabled_sources.items():
            spec = default_registry().get(name)
            if (args.source and name != args.source) or spec is None or not spec.acquisition:
                continue
            ran = True
            try:
                receipt = acquire_tenant_source(tenant, spec, config)
            except Exception as exc:  # noqa: BLE001 - one clean line, no traceback or values
                print(f"error: {tenant.id}: acquire {name}: {exc}", file=sys.stderr)
                failed += 1
                continue
            assert receipt is not None
            _print_acquire(tenant.id, name, receipt)
            if (error := failure(receipt)) is not None:
                print(f"error: {tenant.id}: acquire {name}: {error}", file=sys.stderr)
                failed += 1
        if not ran:
            print(f"{tenant.id}: no enabled source with an acquisition step, skipped")
    return 1 if failed else 0


def _cmd_refresh(args: argparse.Namespace) -> int:
    """`plumber refresh` / `just refresh`: acquire, then replay; the Dagster ingest path."""
    failed = 0
    for tenant in _select(args.tenant):
        results = refresh_tenant(tenant, only=args.source)
        if not results:
            print(f"{tenant.id}: no sources enabled, skipped")
        for r in results:
            if r.acquisition is not None:
                _print_acquire(tenant.id, r.ingest.source, r.acquisition)
            if r.error is not None:
                print(f"error: {tenant.id}: acquire {r.ingest.source}: {r.error}",
                      file=sys.stderr)
                failed += 1
            failed += _print_ingest(r.ingest)
    return 1 if failed else 0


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
    # Imported here: loading Dagster (and the code location) is slow and only this command
    # needs it.
    from dagster import DagsterRunStatus

    from plumber.definitions import PIPELINE_JOB, defs, has_pipeline_job
    from plumber.orchestrate import run_pipeline, ui_url

    # _select validates the ids locally first; Dagster itself knows tenants only as the
    # partition keys built from the same files in definitions.py.
    tenant_ids = [t.id for t in _select(args.tenant)]
    if not tenant_ids:
        return 0
    if args.job == PIPELINE_JOB and not has_pipeline_job(defs):
        print("nothing to run: no tenant enables a source and no dbt model applies to a tenant")
        return 0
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
    p_tenants = sub.add_parser("tenants", help="validate and list tenant configs and sources")
    p_tenants.set_defaults(func=_cmd_tenants)

    p_acquire = sub.add_parser("acquire", help="download a tenant's sources into the cache")
    p_ingest = sub.add_parser(
        "ingest", help="load a tenant's enabled sources into <tenant>_bronze (cached: replay)")
    p_refresh = sub.add_parser("refresh", help="acquire, then ingest")
    for p, func in ((p_acquire, _cmd_acquire), (p_ingest, _cmd_ingest),
                    (p_refresh, _cmd_refresh)):
        p.add_argument("tenant", help="tenant id, or 'all'")
        p.add_argument("--source", help="only this source")
        p.set_defaults(func=func)

    p_dbt = sub.add_parser(
        "dbt",
        help="run dbt for a tenant (default: build)",
        description="Run dbt with the tenant var set, e.g. `plumber dbt <tenant> build -s gold`.",
    )
    p_dbt.add_argument("tenant", help="tenant id, or 'all'")
    # REMAINDER passes everything after the tenant through to dbt untouched, flags included
    # (`just dbt <tenant> test --select gold`). Empty means `build` (transform.dbt_command).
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
    except (TenantConfigError, SourceContractError, CacheError) as exc:
        # Config problems (bad file, unknown tenant, broken source module) print one clean
        # line, not a traceback. Messages never contain config values.
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
