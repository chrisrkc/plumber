"""Run the current source unit suites using existing locked dependencies in a test image.

Rebuild both manifests privately in /tmp, without retagging shared images or using
any provider, host runtime or database. /source is a read-only public-code checkout.
"""

import os
from pathlib import Path
import shutil
import subprocess
import sys

source = Path("/tmp/source")
shutil.copytree("/source", source, ignore=shutil.ignore_patterns(".git", "target", "logs", "__pycache__"))
assert {p.name for p in (source / "scripts/smoke/fixtures/tenants").glob("*.yaml")} == {"smoke_alpha.yaml", "smoke_beta.yaml"}
production = Path("/tmp/production")
fixture = Path("/tmp/fixture-transform")
for path in (production, fixture):
    shutil.copytree(source / "transform", path)
shutil.copytree(source / "scripts/smoke/fixtures/transform", fixture, dirs_exist_ok=True)
os.environ.update(
    DBT_PROJECT_DIR=str(production), DBT_PROFILES_DIR=str(production),
    PLUMBER_FIXTURE_TRANSFORM_DIR=str(fixture), PLUMBER_TRANSFORM_DIR=str(production),
    PLUMBER_CONFIG_DIR=str(source / "config"),
    PLUMBER_DEFAULTS_FILE=str(source / "config/defaults.yaml"),
    PLUMBER_FIXTURES_DIR=str(source / "scripts/smoke/fixtures"),
    PLUMBER_RULE_COPIES_DIR="/tmp/rule-copies",
    WAREHOUSE_HOST="unused", WAREHOUSE_DB="unused", WAREHOUSE_USER="unused",
    DBT_ENV_SECRET_WAREHOUSE_PASSWORD="unused",
)
copies = Path("/tmp/rule-copies")
copies.mkdir()
for src, dst in (("semantic/cube.js", "cube.js"), ("serving/src/plumber_mcp/config.py", "mcp_config.py"),
                 ("scripts/smoke/smoke_test.py", "smoke_test.py")):
    shutil.copyfile(source / src, copies / dst)
for path in (production, fixture):
    subprocess.run(["dbt", "parse", "--quiet", "--no-partial-parse", "--project-dir", str(path),
                    "--vars", "{tenant: manifest_build, plumber_sources: '*'}"], check=True)
sys.exit(subprocess.call(["pytest", "-q", "-c", str(source / "pipelines/pyproject.toml"),
                          str(source / "pipelines/tests")]))
