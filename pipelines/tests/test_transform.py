import json

from plumber.tenants import Tenant
from plumber.transform import dbt_command

TENANT = Tenant.model_validate({"id": "acme_test", "name": "Acme", "timezone": "Europe/Dublin"})


def test_defaults_to_build_with_tenant_var():
    cmd = dbt_command(TENANT)
    assert cmd[:2] == ["dbt", "build"]
    assert cmd[-2] == "--vars"
    assert json.loads(cmd[-1]) == {"tenant": "acme_test"}


def test_passes_dbt_args_through():
    cmd = dbt_command(TENANT, ["test", "--select", "marts"])
    assert cmd[:4] == ["dbt", "test", "--select", "marts"]
    assert json.loads(cmd[-1]) == {"tenant": "acme_test"}
