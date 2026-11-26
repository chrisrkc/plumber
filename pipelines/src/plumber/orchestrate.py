"""Launch the `pipeline` job through the Dagster webserver and wait for the runs.

Runs go through the real deployment path: webserver -> run queue -> daemon -> run launched
in the code location container. One run per tenant (partition), all submitted at once.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass

from dagster import DagsterRunStatus
from dagster_graphql import DagsterGraphQLClient

LOCATION_NAME = "plumber"  # pipelines/workspace.yaml
REPOSITORY_NAME = "__repository__"  # the implicit repository of a Definitions object
TERMINAL = {DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE, DagsterRunStatus.CANCELED}


@dataclass
class PipelineRun:
    tenant_id: str
    run_id: str
    status: DagsterRunStatus
    seconds: float = 0.0


def client() -> DagsterGraphQLClient:
    return DagsterGraphQLClient(
        os.environ.get("DAGSTER_WEBSERVER_HOST", "dagster-webserver"),
        port_number=int(os.environ.get("DAGSTER_WEBSERVER_PORT", "3000")),
    )


def ui_url(run_id: str) -> str:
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

    pending = list(runs)
    while pending:
        if time.monotonic() - started > timeout_seconds:
            break
        time.sleep(poll_seconds)
        for run in list(pending):
            status = gql.get_run_status(run.run_id)
            if status != run.status:
                print(f"{run.tenant_id}: {status.value}", flush=True)
            run.status = status
            if status in TERMINAL:
                run.seconds = time.monotonic() - started
                pending.remove(run)
    return runs
