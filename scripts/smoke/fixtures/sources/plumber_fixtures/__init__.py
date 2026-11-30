"""Test-only source modules for Plumber. Never part of a production image.

What: package marker for the synthetic fixture source (synthetic.py).
Why: platform tests need a real source to exercise the source contract, dlt loads, dbt and
    Cube end to end, without shipping fake data in production
    (docs/adr/0015-test-isolation-and-empty-catalogue.md).
Component: copied only into the `test` and `smoke` stages of pipelines/Dockerfile, at
    /opt/plumber/fixtures/sources (on PYTHONPATH there).
Used by: pipelines/tests/ (unit tests) and, through PLUMBER_EXTRA_SOURCE_MODULES, the smoke
    stack's Dagster code location (scripts/smoke/compose.smoke.yaml).
Uses: nothing.
"""
