"""Dummy source: deterministic fake data for a fictional trades business.

Three tables: customers, jobs and invoices. The same settings always produce the same
rows, so loads are repeatable and tests can assert exact values. Nothing here is real:
names are placeholders, and amounts and VAT rates are illustrative, not tax logic.

What: generate() builds customers, jobs and invoices in memory from a tenant's
    DummySourceConfig (seed, customer count, date range); dummy_source() wraps them as a dlt
    source with three resources (raw tables dummy_customers, dummy_jobs, dummy_invoices), each
    with a primary key, declared column types and write_disposition "merge".
Why: v0 proves the plumbing with dummy data only (AGENTS.md). The dummy source is described in
    docs/adr/0006-ingestion-dlt.md: deterministic data from a seed in the tenant config, column
    types declared rather than inferred, `max_table_nesting=0`, merge on primary keys.
Component: dlt ingestion. Runs at run time inside the plumber-pipelines image, in dagster-code
    (Dagster asset `ingest_dummy`) or the one-off `pipelines` service (`just ingest`); loads
    into `<tenant>_raw` in the Postgres warehouse.
Used by: plumber/ingest.py (SOURCE_NAME, dummy_source, table_names); plumber/definitions.py
    (SOURCE_NAME and TABLES, for the asset keys dummy/<table>); pipelines/tests/
    test_dummy_source.py (generate, table_names). Its settings come from `sources.dummy` in
    tenants/<id>.yaml. Downstream: transform/models/staging/dummy/_dummy__sources.yml declares
    these tables as dbt source `dummy` (description points back here), the stg_dummy__* models
    rename and cast them, and scripts/smoke/smoke_test.py reconciles Cube's invoiced revenue
    with a SQL sum over <tenant>_raw.dummy_invoices.
Uses: plumber.tenants (DummySourceConfig).
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

import dlt
from dlt.common.schema.typing import TTableSchemaColumns

from plumber.tenants import DummySourceConfig

# Source name: prefix of the raw table names and first part of the Dagster asset keys
# (definitions.py); must equal the dbt source name in _dummy__sources.yml.
SOURCE_NAME = "dummy"

# Money is Decimal rounded to cents, never float, so amounts and sums are exact.
CENT = Decimal("0.01")

# Job type -> (min, max) quoted net amount in EUR. Fictional.
JOB_TYPES: dict[str, tuple[int, int]] = {
    "boiler_service": (120, 260),
    "emergency_callout": (90, 350),
    "rewire": (2_500, 7_000),
    "bathroom_refit": (3_500, 9_500),
    "heat_pump_install": (6_000, 14_000),
}
# Relative frequency of each job type, in the order of JOB_TYPES.
JOB_TYPE_WEIGHTS = [30, 25, 15, 18, 12]
# Illustrative only.
VAT_RATES = [Decimal("0.135"), Decimal("0.23")]
VAT_RATE_WEIGHTS = [85, 15]
COUNTIES = ["Dublin", "Cork", "Galway", "Limerick", "Kildare", "Meath", "Wicklow", "Louth"]
# Jobs whose final net amount reaches the threshold are billed as a deposit invoice (this
# share of the net) plus a final invoice for the rest, so one job can have two invoices.
DEPOSIT_THRESHOLD = Decimal("5000")
DEPOSIT_SHARE = Decimal("0.30")
# Invoice due date = issued date + this many days; unpaid invoices past it are "overdue".
PAYMENT_TERMS_DAYS = 30


@dataclass(frozen=True)
class DummyData:
    """All generated rows, one list of dicts per table (keys = column names)."""

    customers: list[dict[str, Any]]
    jobs: list[dict[str, Any]]
    invoices: list[dict[str, Any]]


def _money(value: Decimal | float) -> Decimal:
    """Round to cents, half up. Going through str() avoids binary float artefacts."""
    return Decimal(str(value)).quantize(CENT, rounding=ROUND_HALF_UP)


def _random_date(rng: random.Random, start: date, end: date) -> date:
    """A random day in [start, end]; start itself if end is not after start."""
    return start + timedelta(days=rng.randint(0, max((end - start).days, 0)))


def generate(config: DummySourceConfig) -> DummyData:
    """Build all rows in memory. Pure function of the config."""
    # One private RNG seeded from the config (not the global `random`), so the output depends
    # only on the config. Call order matters: changing the sequence of rng calls below
    # changes every tenant's data.
    rng = random.Random(config.seed)
    start, end = config.start_date, config.end_date

    customers: list[dict[str, Any]] = []
    jobs: list[dict[str, Any]] = []
    invoices: list[dict[str, Any]] = []

    for customer_id in range(1, config.customers + 1):
        # Created no later than 30 days before end_date.
        created = _random_date(rng, start, end - timedelta(days=30))
        customers.append(
            {
                "customer_id": customer_id,
                "customer_name": f"Customer {customer_id:04d}",
                "segment": rng.choices(["residential", "commercial"], weights=[75, 25])[0],
                "county": rng.choice(COUNTIES),
                "created_date": created,
            }
        )

        # 1 to 6 jobs per customer, created on or after the customer.
        for _ in range(rng.randint(1, 6)):
            job_id = len(jobs) + 1
            job_type = rng.choices(list(JOB_TYPES), weights=JOB_TYPE_WEIGHTS)[0]
            low, high = JOB_TYPES[job_type]
            quoted = _money(rng.uniform(low, high))
            job_created = _random_date(rng, created, end)
            status = rng.choices(
                ["completed", "scheduled", "quoted", "cancelled"], weights=[72, 10, 10, 8]
            )[0]
            completed = None
            if status == "completed":
                completed = job_created + timedelta(days=rng.randint(1, 30))
                # A job can't be completed after the data's end date ("now"); treat it as
                # still scheduled instead.
                if completed > end:
                    status, completed = "scheduled", None
            jobs.append(
                {
                    "job_id": job_id,
                    "customer_id": customer_id,
                    "job_type": job_type,
                    "status": status,
                    "quoted_net_amount": quoted,
                    "created_date": job_created,
                    "completed_date": completed,
                }
            )

            # Only completed jobs are invoiced (tests/test_dummy_source.py checks this).
            if completed is None:
                continue
            vat_rate = rng.choices(VAT_RATES, weights=VAT_RATE_WEIGHTS)[0]
            # The final amount varies from the quote by -10% to +15%.
            final_net = _money(quoted * Decimal(str(round(rng.uniform(0.9, 1.15), 4))))
            if final_net >= DEPOSIT_THRESHOLD:
                # Deposit invoice: issued within 5 days of the job's creation, never after
                # completion; the final invoice then bills the remainder.
                deposit_net = _money(final_net * DEPOSIT_SHARE)
                deposit_date = min(job_created + timedelta(days=rng.randint(0, 5)), completed)
                invoices.append(_invoice(rng, len(invoices) + 1, job_id, deposit_date,
                                         deposit_net, vat_rate, end))
                final_net = final_net - deposit_net
            invoices.append(_invoice(rng, len(invoices) + 1, job_id, completed,
                                     final_net, vat_rate, end))

    return DummyData(customers=customers, jobs=jobs, invoices=invoices)


def _invoice(
    rng: random.Random,
    invoice_id: int,
    job_id: int,
    issued: date,
    net: Decimal,
    vat_rate: Decimal,
    as_of: date,
) -> dict[str, Any]:
    """One invoice row. `as_of` is the data's end date, treated as "today": nothing is paid
    after it, and the status (paid / overdue / sent) is as of that date."""
    vat = _money(net * vat_rate)
    due = issued + timedelta(days=PAYMENT_TERMS_DAYS)
    paid_date = None
    # 85% of invoices get a payment date 0-60 days after issue, kept only if it is not in
    # the future relative to as_of.
    if rng.random() < 0.85:
        candidate = issued + timedelta(days=rng.randint(0, 60))
        if candidate <= as_of:
            paid_date = candidate
    if paid_date is not None:
        status = "paid"
    elif due < as_of:
        status = "overdue"
    else:
        status = "sent"
    # gross = net + vat exactly (both already rounded to cents); the dbt singular test
    # transform/tests/assert_invoice_gross_equals_net_plus_vat.sql checks the same invariant
    # on fct_invoices.
    return {
        "invoice_id": invoice_id,
        "invoice_number": f"INV-{invoice_id:06d}",
        "job_id": job_id,
        "issued_date": issued,
        "due_date": due,
        "net_amount": net,
        "vat_rate": vat_rate,
        "vat_amount": vat,
        "gross_amount": net + vat,
        "status": status,
        "paid_date": paid_date,
    }


# --- dlt table schemas --------------------------------------------------------------
# Column types are declared, not inferred, so empty or all-null columns (e.g. paid_date
# when nothing is paid yet) still get the right Postgres type (ADR 0006). The dbt staging
# models cast to the same types.


def _money_col() -> dict[str, Any]:
    """A non-null money column: numeric(12, 2) in Postgres."""
    return {"data_type": "decimal", "precision": 12, "scale": 2, "nullable": False}


CUSTOMERS_COLUMNS: TTableSchemaColumns = {
    "customer_id": {"data_type": "bigint", "nullable": False},
    "customer_name": {"data_type": "text", "nullable": False},
    "segment": {"data_type": "text", "nullable": False},
    "county": {"data_type": "text", "nullable": False},
    "created_date": {"data_type": "date", "nullable": False},
}
JOBS_COLUMNS: TTableSchemaColumns = {
    "job_id": {"data_type": "bigint", "nullable": False},
    "customer_id": {"data_type": "bigint", "nullable": False},
    "job_type": {"data_type": "text", "nullable": False},
    "status": {"data_type": "text", "nullable": False},
    "quoted_net_amount": _money_col(),
    "created_date": {"data_type": "date", "nullable": False},
    "completed_date": {"data_type": "date", "nullable": True},
}
INVOICES_COLUMNS: TTableSchemaColumns = {
    "invoice_id": {"data_type": "bigint", "nullable": False},
    "invoice_number": {"data_type": "text", "nullable": False},
    "job_id": {"data_type": "bigint", "nullable": False},
    "issued_date": {"data_type": "date", "nullable": False},
    "due_date": {"data_type": "date", "nullable": False},
    "net_amount": _money_col(),
    "vat_rate": {"data_type": "decimal", "precision": 5, "scale": 4, "nullable": False},
    "vat_amount": _money_col(),
    "gross_amount": _money_col(),
    "status": {"data_type": "text", "nullable": False},
    "paid_date": {"data_type": "date", "nullable": True},
}

# Raw table names are prefixed with the source name so several sources can share
# <tenant>_raw without clashing.
# Shape: short name (a DummyData attribute, and the table name in dbt's source and in the
# Dagster asset key) -> (raw table name, primary key used for merge, column schema).
TABLES = {
    "customers": (f"{SOURCE_NAME}_customers", "customer_id", CUSTOMERS_COLUMNS),
    "jobs": (f"{SOURCE_NAME}_jobs", "job_id", JOBS_COLUMNS),
    "invoices": (f"{SOURCE_NAME}_invoices", "invoice_id", INVOICES_COLUMNS),
}


# max_table_nesting=0 keeps raw tables flat: dlt won't split nested values into child tables.
@dlt.source(name=SOURCE_NAME, max_table_nesting=0)
def dummy_source(config: DummySourceConfig) -> Any:
    """The dlt source: one resource per table in TABLES, loaded with `merge` on the primary
    key so a rerun with the same config updates rows in place instead of duplicating them."""
    data = generate(config)
    for attr, (table_name, primary_key, columns) in TABLES.items():
        yield dlt.resource(
            getattr(data, attr),
            name=table_name,
            primary_key=primary_key,
            write_disposition="merge",
            columns=columns,
        )


def table_names() -> list[str]:
    """Raw table names, e.g. ["dummy_customers", "dummy_jobs", "dummy_invoices"]."""
    return [table_name for table_name, _, _ in TABLES.values()]
