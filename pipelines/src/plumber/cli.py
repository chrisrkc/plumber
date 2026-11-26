"""Command line: `plumber tenants`, `plumber ingest <tenant>|all`, `plumber dbt <tenant>|all`."""

from __future__ import annotations

import argparse
import sys

from plumber.ingest import ingest_tenant
from plumber.tenants import Tenant, TenantConfigError, load_tenants
from plumber.transform import dbt_command, run_dbt


def _select(tenant_arg: str) -> list[Tenant]:
    tenants = load_tenants()
    if tenant_arg == "all":
        return list(tenants.values())
    if tenant_arg in tenants:
        return [tenants[tenant_arg]]
    raise TenantConfigError(f"unknown tenant {tenant_arg!r} (known: {', '.join(tenants)})")


def _cmd_tenants(_: argparse.Namespace) -> int:
    tenants = load_tenants()
    for tenant in tenants.values():
        sources = [name for name, cfg in tenant.sources if cfg is not None]
        print(f"{tenant.id:<20} {tenant.name:<30} sources: {', '.join(sources) or '-'}")
    print(f"{len(tenants)} tenant(s) valid.")
    return 0


def _cmd_ingest(args: argparse.Namespace) -> int:
    for tenant in _select(args.tenant):
        results = ingest_tenant(tenant)
        if not results:
            print(f"{tenant.id}: no sources configured, skipped")
        for r in results:
            print(f"{r.tenant_id}: source {r.source} -> schema {r.dataset}")
            for table in r.totals:
                print(f"  {table:<20} loaded {r.loaded[table]:>6}   total {r.totals[table]:>6}")
    return 0


def _cmd_dbt(args: argparse.Namespace) -> int:
    for tenant in _select(args.tenant):
        print(f"== {tenant.id}: {' '.join(dbt_command(tenant, args.dbt_args))}", flush=True)
        code = run_dbt(tenant, args.dbt_args)
        if code != 0:
            print(f"error: dbt failed for {tenant.id} (exit {code})", file=sys.stderr)
            return code
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="plumber", description="Plumber pipeline commands.")
    sub = parser.add_subparsers(dest="command", required=True)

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
    p_dbt.add_argument("dbt_args", nargs=argparse.REMAINDER, help="dbt command and flags")
    p_dbt.set_defaults(func=_cmd_dbt)

    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except TenantConfigError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
