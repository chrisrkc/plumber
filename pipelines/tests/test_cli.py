"""The `plumber` CLI works with no tenants and with a tenant that has no sources.

What: runs plumber.cli.main in-process against an empty tenants folder and against a folder
    holding one tenant with no sources: `tenants`, `ingest all`, `ingest <tenant>` and
    `dbt all` succeed and say there is nothing to do; a config error exits 2 without
    echoing values.
Why: an empty catalogue and an empty tenant list are normal states in Phase 0
    (docs/adr/0015-test-isolation-and-empty-catalogue.md), not errors.
Component: unit tests in the pipelines-test container. No database: nothing here connects.
Used by: `just test`.
Uses: plumber.cli; env vars PLUMBER_TENANTS_DIR and PLUMBER_DEFAULTS_FILE (monkeypatched).
"""

import pytest
from conftest import CONFIG_DIR

from plumber.cli import main


@pytest.fixture
def tenants_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("PLUMBER_TENANTS_DIR", str(tmp_path))
    monkeypatch.setenv("PLUMBER_DEFAULTS_FILE", str(CONFIG_DIR / "defaults.yaml"))
    return tmp_path


def test_no_tenants(tenants_dir, capsys):
    assert main(["tenants"]) == 0
    out = capsys.readouterr().out
    assert "0 tenant(s) valid" in out
    assert "registered sources: none" in out
    assert main(["ingest", "all"]) == 0
    assert main(["dbt", "all"]) == 0
    assert "nothing to do" in capsys.readouterr().out


def test_tenant_without_sources(tenants_dir, capsys):
    (tenants_dir / "quiet_tenant.yaml").write_text("id: quiet_tenant\nname: Quiet\n",
                                                   encoding="utf-8")
    assert main(["tenants"]) == 0
    assert "quiet_tenant" in capsys.readouterr().out
    # No sources enabled: nothing is loaded, and no warehouse connection is attempted
    # (the test container has no WAREHOUSE_* variables).
    assert main(["ingest", "quiet_tenant"]) == 0
    assert "no sources enabled, skipped" in capsys.readouterr().out


def test_config_error_exits_2_without_echo(tenants_dir, capsys):
    secret = "pasted-secret-value-for-cli-test-0123456789"
    (tenants_dir / "bad_tenant.yaml").write_text(
        f"id: bad_tenant\nname: Bad\napi_key: {secret}\n", encoding="utf-8")
    assert main(["tenants"]) == 2
    err = capsys.readouterr().err
    assert "api_key" in err and secret not in err
