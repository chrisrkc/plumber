from pathlib import Path

import pytest

from plumber.tenants import TenantConfigError, load_tenant, load_tenants, tenants_dir

VALID = """\
id: {id}
name: Test tenant
timezone: Europe/Dublin
sources:
  dummy:
    seed: 7
    customers: 5
    start_date: 2025-01-01
    end_date: 2025-12-31
"""


def write(directory: Path, filename: str, text: str) -> Path:
    path = directory / filename
    path.write_text(text, encoding="utf-8")
    return path


def test_repo_demo_tenants_are_valid():
    tenants = load_tenants(tenants_dir())
    assert {"demo_alpha", "demo_beta"} <= set(tenants)
    for tenant in tenants.values():
        assert tenant.sources.dummy is not None
    seeds = {t.sources.dummy.seed for t in tenants.values()}
    assert len(seeds) == len(tenants), "demo tenants need different seeds"


def test_valid_file_and_schema_names(tmp_path):
    write(tmp_path, "acme_test.yaml", VALID.format(id="acme_test"))
    tenant = load_tenant("acme_test", tmp_path)
    assert tenant.currency == "EUR"
    assert tenant.schema("raw") == "acme_test_raw"
    assert tenant.schema("marts") == "acme_test_marts"


@pytest.mark.parametrize(
    "bad_id",
    ["Acme", "1acme", "a", "acme-test", "acme test", "pg_acme", "a" * 32, "acme;drop"],
)
def test_bad_tenant_ids_are_rejected(tmp_path, bad_id):
    write(tmp_path, "t.yaml", VALID.format(id=f'"{bad_id}"'))
    with pytest.raises(TenantConfigError):
        load_tenants(tmp_path)


def test_file_name_must_match_id(tmp_path):
    write(tmp_path, "other.yaml", VALID.format(id="acme_test"))
    with pytest.raises(TenantConfigError, match="must match"):
        load_tenants(tmp_path)


def test_unknown_keys_are_rejected(tmp_path):
    write(tmp_path, "acme_test.yaml", VALID.format(id="acme_test") + "api_key: oops\n")
    with pytest.raises(TenantConfigError, match="api_key"):
        load_tenants(tmp_path)


def test_unknown_timezone_is_rejected(tmp_path):
    text = VALID.format(id="acme_test").replace("Europe/Dublin", "Mars/Olympus")
    write(tmp_path, "acme_test.yaml", text)
    with pytest.raises(TenantConfigError, match="timezone"):
        load_tenants(tmp_path)


def test_dates_must_be_in_order(tmp_path):
    text = VALID.format(id="acme_test").replace("2025-12-31", "2024-12-31")
    write(tmp_path, "acme_test.yaml", text)
    with pytest.raises(TenantConfigError, match="end_date"):
        load_tenants(tmp_path)


def test_unknown_tenant(tmp_path):
    write(tmp_path, "acme_test.yaml", VALID.format(id="acme_test"))
    with pytest.raises(TenantConfigError, match="unknown tenant"):
        load_tenant("nobody", tmp_path)


def test_empty_folder(tmp_path):
    with pytest.raises(TenantConfigError, match="no tenant files"):
        load_tenants(tmp_path)
