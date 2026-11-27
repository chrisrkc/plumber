"""Launch the `pipeline` job through the Dagster webserver and wait for the runs.

Runs go through the real deployment path: webserver -> run queue -> daemon -> run launched
in the code location container. One run per tenant (partition), all submitted at once.

What: run_pipeline() submits one run of a Dagster job per tenant over the webserver's GraphQL
    API, polls until every run finishes or a timeout passes, and returns their statuses;
    ui_url() builds a browser link to a run.
Why: one command that runs the whole pipeline the same way a scheduled run would, and exits
    non-zero if any run fails (docs/adr/0008-orchestration-dagster.md, "One command").
Component: tooling for Dagster. Runs inside the dagster-code container (`docker compose exec`),
    which is on the compose network with dagster-webserver; the runs then execute in
    dagster-code too (DefaultRunLauncher, pipelines/dagster.yaml).
Used by: plumber/cli.py `_cmd_pipeline` (`plumber pipeline`, i.e. `just pipeline [tenant]`),
    imported lazily there. The smoke test (scripts/smoke/smoke_test.py) does the same over
    raw GraphQL with its own code, not this module.
Uses: the dagster-graphql client (pipelines/pyproject.toml); env vars DAGSTER_WEBSERVER_HOST,
    DAGSTER_WEBSERVER_PORT and PLUMBER_DAGSTER_UI_URL (set on dagster-code in compose.yaml;
    the UI URL uses the host port DAGSTER_PORT); the code location name from
    pipelines/workspace.yaml; the job from plumber/definitions.py.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass

from dagster import DagsterRunStatus
from dagster_graphql import DagsterGraphQLClient

LOCATION_NAME = "plumber"  # pipelines/workspace.yaml
REPOSITORY_NAME = "__repository__"  # the implicit repository of a Definitions object
# Statuses after which a run won't change again; polling stops for it.
TERMINAL = {DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE, DagsterRunStatus.CANCELED}


@dataclass
class PipelineRun:
    """One submitted run. `status` and `seconds` are updated while polling. `seconds` is the
    time from submission until the run was seen in a terminal status (queue time included);
    it stays 0 until then, which cli.py uses to report timeouts."""

    tenant_id: str
    run_id: str
    status: DagsterRunStatus
    seconds: float = 0.0


def client() -> DagsterGraphQLClient:
    """GraphQL client for the webserver, addressed by its compose service name by default."""
    return DagsterGraphQLClient(
        os.environ.get("DAGSTER_WEBSERVER_HOST", "dagster-webserver"),
        port_number=int(os.environ.get("DAGSTER_WEBSERVER_PORT", "3000")),
    )


def ui_url(run_id: str) -> str:
    """Link to a run in the Dagster UI as seen from the host browser (not the internal
    service name), e.g. http://localhost:3000/runs/<id>."""
    base = os.environ.get("PLUMBER_DAGSTER_UI_URL", "http://localhost:3000").rstrip("/")
    return f"{base}/runs/{run_id}"


def run_pipeline(
    tenant_ids: list[str],
    job_name: str,
    timeout_seconds: float = 900,
    poll_seconds: float = 2,
    gql: DagsterGraphQLClient | None = None,
) -> list[PipelineRun]:
    """Submit one run per tenant, then wait until all are finished or the timeout passes."""
    gql = gql or client()
    started = time.monotonic()
    # The "dagster/partition" tag makes the run a partitioned run for that tenant, which is
    # how definitions.py's assets get their partition key. "plumber/trigger" just records
    # where the run came from (the smoke test tags its runs "smoke").
    runs = [
        PipelineRun(
            tenant_id=tenant_id,
            run_id=gql.submit_job_execution(
                job_name,
                repository_location_name=LOCATION_NAME,
                repository_name=REPOSITORY_NAME,
                tags={"dagster/partition": tenant_id, "plumber/trigger": "cli"},
            ),
            status=DagsterRunStatus.QUEUED,
        )
        for tenant_id in tenant_ids
    ]
    for run in runs:
        print(f"{run.tenant_id}: submitted {ui_url(run.run_id)}", flush=True)

    # Poll every run until all are terminal. The daemon starts at most max_concurrent_runs
    # (4, pipelines/dagster.yaml) at once, so with many tenants some stay QUEUED for a while.
    # On timeout, runs still pending keep running in Dagster; we just stop waiting.
    pending = list(runs)
    while pending:
        if time.monotonic() - started > timeout_seconds:
            break
        time.sleep(poll_seconds)
        for run in list(pending):
            status = gql.get_run_status(run.run_id)
            # Print status transitions only, so the output stays short.
            if status != run.status:
                print(f"{run.tenant_id}: {status.value}", flush=True)
            run.status = status
            if status in TERMINAL:
                run.seconds = time.monotonic() - started
                pending.remove(run)
    return runs
