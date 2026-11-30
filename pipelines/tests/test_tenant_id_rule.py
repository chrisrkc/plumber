"""Every copy of the tenant id rule matches the one in plumber.tenants.

What: reads the four other places that validate a tenant id and checks each uses exactly
    TENANT_ID_PATTERN from pipelines/src/plumber/tenants.py and also refuses the `pg_` prefix;
    and checks the dbt macro allows models in exactly the dbt-built medallion layers (the
    Layer of tenants.py minus bronze, which only dlt writes).
Why: the rule has to be enforced in four languages and five processes (Python pipelines, the
    dbt macro, Cube's JavaScript config, the MCP server and the smoke test, which shares no
    code with the services on purpose), so it can't be imported from one place. This test
    stops the copies drifting apart: a tenant accepted by one layer and refused by another
    would fail at run time, or worse, a looser copy would let a bad id into a schema name.
Component: unit tests, in the `pipelines-test` container (`just test`).
Used by: pytest (testpaths in pipelines/pyproject.toml).
Uses: plumber.tenants.TENANT_ID_PATTERN; /opt/plumber/transform/macros/generate_schema_name.sql
    (copied into the image by pipelines/Dockerfile); semantic/cube.js,
    serving/src/plumber_mcp/config.py and scripts/smoke/smoke_test.py, mounted read-only under
    /opt/plumber/rule-copies by the pipelines-test service in compose.yaml.
"""

import os
import re
from pathlib import Path

import pytest

from plumber.tenants import LAYERS, TENANT_ID_PATTERN

COPIES_DIR = Path(os.environ.get("PLUMBER_RULE_COPIES_DIR", "/opt/plumber/rule-copies"))
TRANSFORM_DIR = Path(os.environ.get("PLUMBER_TRANSFORM_DIR", "/opt/plumber/transform"))

# File -> regex that captures the pattern literal in that file's own syntax.
COPIES = {
    TRANSFORM_DIR / "macros" / "generate_schema_name.sql": r"modules\.re\.match\('([^']+)'",
    COPIES_DIR / "cube.js": r"const TENANT_ID = /(.+)/;",
    COPIES_DIR / "mcp_config.py": r'TENANT_ID = re\.compile\(r"([^"]+)"\)',
    COPIES_DIR / "smoke_test.py": r'TENANT_ID = re\.compile\(r"([^"]+)"\)',
}


@pytest.mark.parametrize("path", list(COPIES), ids=lambda p: p.name)
def test_copy_matches_tenants_py(path):
    assert path.is_file(), f"{path} not found (is it mounted? see pipelines-test in compose.yaml)"
    text = path.read_text(encoding="utf-8")
    found = re.findall(COPIES[path], text)
    assert found == [TENANT_ID_PATTERN], f"{path.name}: tenant id pattern {found!r}"
    # Each copy must also refuse ids starting with pg_ (reserved by Postgres).
    assert re.search(r"""\.(startswith|startsWith)\(['"]pg_['"]\)""", text), f"{path.name}: no pg_ check"


def test_dbt_macro_layers_match_tenants_py():
    # docs/adr/0012-medallion-schemas.md: dlt writes bronze; dbt models build silver and gold.
    text = (TRANSFORM_DIR / "macros" / "generate_schema_name.sql").read_text(encoding="utf-8")
    found = re.findall(r"set model_layers = \[([^\]]*)\]", text)
    assert len(found) == 1, "model_layers list not found in generate_schema_name.sql"
    layers = [x.strip().strip("'") for x in found[0].split(",")]
    assert layers == [layer for layer in LAYERS if layer != "bronze"]
