"""Dummy source: deterministic fake data for a fictional trades business.

Three tables: customers, jobs and invoices. The same settings always produce the same
rows, so loads are repeatable and tests can assert exact values. Nothing here is real:
names are placeholders, and amounts and VAT rates are illustrative, not tax logic.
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

SOURCE_NAME = "dummy"

CENT = Decimal("0.01")

# Job type -> (min, max) quoted net amount in EUR. Fictional.
JOB_TYPES: dict[str, tuple[int, int]] = {
    "boiler_service": (120, 260),
    "emergency_callout": (90, 350),
    "rewire": (2_500, 7_000),
    "bathroom_refit": (3_500, 9_500),
    "heat_pump_install": (6_000, 14_000),
}
JOB_TYPE_WEIGHTS = [30, 25, 15, 18, 12]
# Illustrative only.
VAT_RATES = [Decimal("0.135"), Decimal("0.23")]
VAT_RATE_WEIGHTS = [85, 15]
COUNTIES = ["Dublin", "Cork", "Galway", "Limerick", "Kildare", "Meath", "Wicklow", "Louth"]
DEPOSIT_THRESHOLD = Decimal("5000")
DEPOSIT_SHARE = Decimal("0.30")
PAYMENT_TERMS_DAYS = 30


@dataclass(frozen=True)
class DummyData:
    customers: list[dict[str, Any]]
    jobs: list[dict[str, Any]]
    invoices: list[dict[str, Any]]


def _money(value: Decimal | float) -> Decimal:
    return Decimal(str(value)).quantize(CENT, rounding=ROUND_HALF_UP)


def _random_date(rng: random.Random, start: date, end: date) -> date:
    return start + timedelta(days=rng.randint(0, max((end - start).days, 0)))


def generate(config: DummySourceConfig) -> DummyData:
    """Build all rows in memory. Pure function of the config."""
    rng = random.Random(config.seed)
    start, end = config.start_date, config.end_date

    customers: list[dict[str, Any]] = []
    jobs: list[dict[str, Any]] = []
    invoices: list[dict[str, Any]] = []

    for customer_id in range(1, config.customers + 1):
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

            if completed is None:
                continue
            vat_rate = rng.choices(VAT_RATES, weights=VAT_RATE_WEIGHTS)[0]
            final_net = _money(quoted * Decimal(str(round(rng.uniform(0.9, 1.15), 4))))
            if final_net >= DEPOSIT_THRESHOLD:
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
    vat = _money(net * vat_rate)
    due = issued + timedelta(days=PAYMENT_TERMS_DAYS)
    paid_date = None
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


def _money_col() -> dict[str, Any]:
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
TABLES = {
    "customers": (f"{SOURCE_NAME}_customers", "customer_id", CUSTOMERS_COLUMNS),
    "jobs": (f"{SOURCE_NAME}_jobs", "job_id", JOBS_COLUMNS),
    "invoices": (f"{SOURCE_NAME}_invoices", "invoice_id", INVOICES_COLUMNS),
}


@dlt.source(name=SOURCE_NAME, max_table_nesting=0)
def dummy_source(config: DummySourceConfig) -> Any:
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
    return [table_name for table_name, _, _ in TABLES.values()]
