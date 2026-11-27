"""dlt sources. One module per source; each defines SOURCE_NAME and a dlt source.

What: package marker for plumber.sources. No code; v0 has one source module, dummy.py.
Why: ingestion is done with dlt (docs/adr/0006-ingestion-dlt.md); each source lives in its own
    module so its raw tables are named `<SOURCE_NAME>_<table>` and several sources can share
    one `<tenant>_raw` schema.
Component: dlt ingestion, inside the plumber-pipelines image (dagster-code, pipelines and
    pipelines-test containers).
Used by: plumber/ingest.py and plumber/definitions.py (`from plumber.sources import dummy`);
    pipelines/tests/test_dummy_source.py (`from plumber.sources.dummy import ...`).
Uses: nothing itself.
"""
