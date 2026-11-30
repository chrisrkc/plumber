"""Synthetic test source: deterministic, meaningless rows for platform tests only.

Two tables: items (id, name, category) and observations (one amount per item and day). The
same settings always give the same rows, so loads are repeatable and tests can assert exact
counts and sums. The data means nothing and is not modelled on any business or provider.

What: SyntheticConfig (typed settings), generate() (rows in memory) and SOURCE, the
    SourceSpec that registers it: Bronze tables synthetic_items and synthetic_observations,
    each with a primary key, declared column types and write_disposition "merge".
Why: exercises the source contract (plumber.sources) and the whole Bronze -> Silver -> Gold ->
    Cube -> MCP chain in tests, from an explicitly isolated fixture folder rather than a
    production source (docs/adr/0014-source-contract.md,
    docs/adr/0015-test-isolation-and-empty-catalogue.md).
Component: test images only (`test` and `smoke` stages of pipelines/Dockerfile).
Used by: pipelines/tests/ (registry, tenants, ingest and definitions tests); the smoke stack,
    which sets PLUMBER_EXTRA_SOURCE_MODULES=plumber_fixtures.synthetic; the fixture dbt
    sources file scripts/smoke/fixtures/transform/models/bronze/synthetic/_synthetic__sources.yml
    and scripts/smoke/smoke_test.py (independent SQL sums over the Bronze tables).
Uses: plumber.sources (SourceConfig, SourceSpec, TableSpec), dlt.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

import dlt
from dlt.common.schema.typing import TTableSchemaColumns
from pydantic import Field

from plumber.sources import SourceConfig, SourceContext, SourceSpec, TableSpec

NAME = "synthetic"
CENT = Decimal("0.01")
CATEGORIES = ["red", "green", "blue"]


class SyntheticConfig(SourceConfig):
    """Settings in a fixture tenant file under `sources.synthetic`."""

    seed: int
    items: int = Field(ge=1, le=500)
    days: int = Field(ge=1, le=400)
    start_date: date


@dataclass(frozen=True)
class SyntheticData:
    items: list[dict[str, Any]]
    observations: list[dict[str, Any]]


def generate(config: SyntheticConfig) -> SyntheticData:
    """All rows, from the config alone (a private RNG seeded from it)."""
    rng = random.Random(config.seed)
    items = [
        {"item_id": i, "item_name": f"item {i:03d}", "category": rng.choice(CATEGORIES)}
        for i in range(1, config.items + 1)
    ]
    observations = []
    for item in items:
        for day in range(config.days):
            # Not every item has a value every day.
            if rng.random() < 0.3:
                continue
            amount = Decimal(str(rng.uniform(1, 100))).quantize(CENT, rounding=ROUND_HALF_UP)
            observations.append(
                {
                    "observation_id": len(observations) + 1,
                    "item_id": item["item_id"],
                    "observed_on": config.start_date + timedelta(days=day),
                    "amount": amount,
                }
            )
    return SyntheticData(items=items, observations=observations)


ITEMS_COLUMNS: TTableSchemaColumns = {
    "item_id": {"data_type": "bigint", "nullable": False},
    "item_name": {"data_type": "text", "nullable": False},
    "category": {"data_type": "text", "nullable": False},
}
OBSERVATIONS_COLUMNS: TTableSchemaColumns = {
    "observation_id": {"data_type": "bigint", "nullable": False},
    "item_id": {"data_type": "bigint", "nullable": False},
    "observed_on": {"data_type": "date", "nullable": False},
    "amount": {"data_type": "decimal", "precision": 12, "scale": 2, "nullable": False},
}


@dlt.source(name=NAME, max_table_nesting=0)
def _synthetic_source(config: SyntheticConfig) -> Any:
    data = generate(config)
    yield dlt.resource(
        data.items, name=f"{NAME}_items", primary_key="item_id",
        write_disposition="merge", columns=ITEMS_COLUMNS,
    )
    yield dlt.resource(
        data.observations, name=f"{NAME}_observations", primary_key="observation_id",
        write_disposition="merge", columns=OBSERVATIONS_COLUMNS,
    )


def build(config: SyntheticConfig, context: SourceContext) -> Any:
    """The dlt source for one tenant. No network access; the context is unused."""
    return _synthetic_source(config)


SOURCE = SourceSpec(
    name=NAME,
    description="Synthetic test data (fixtures only).",
    config_model=SyntheticConfig,
    tables=(
        TableSpec("items", primary_key=("item_id",), description="Synthetic items"),
        TableSpec("observations", primary_key=("observation_id",),
                  description="Synthetic observations"),
    ),
    build=build,
)
