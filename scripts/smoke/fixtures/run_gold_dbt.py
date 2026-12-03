"""Build the real Gold model/tests over synthetic Silver in the dedicated probe only."""
import os
from pathlib import Path
import shutil
import subprocess

project = Path("/tmp/gold-project")
shutil.copytree("/source/transform", project)
os.environ.update(DBT_PROJECT_DIR=str(project), DBT_PROFILES_DIR=str(project),
                  WAREHOUSE_HOST="127.0.0.1", WAREHOUSE_DB="postgres", WAREHOUSE_USER="postgres",
                  DBT_ENV_SECRET_WAREHOUSE_PASSWORD="synthetic")
from plumber.sources import default_registry
from plumber.tenants import load_defaults, load_tenants
from plumber.transform import dbt_command

tenant = load_tenants(Path("/source/scripts/smoke/fixtures/tenants/gold"),
                      load_defaults(Path("/source/config/defaults.yaml")), default_registry())["case_tenant"]
subprocess.run(dbt_command(tenant, ["build", "--select", "fct_fixture_outcome"]), check=True)
