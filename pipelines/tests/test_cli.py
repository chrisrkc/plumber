"""The `plumber` CLI works with no tenants and with a tenant that has no sources.

What: runs plumber.cli.main in-process against an empty tenants folder and against a folder
    holding one tenant with no sources: `tenants`, `ingest all`, `ingest <tenant>` and
    `dbt all` succeed and say there is nothing to do; `acquire` exits 1 for a stopped or
    interrupted session and 0 for complete, complete_with_gaps and blocked, listing at most
    20 gaps; a config error exits 2 without echoing values.
Why: an empty catalogue and an empty tenant list are normal states in Phase 0
    (docs/adr/0015-test-isolation-and-empty-catalogue.md), not errors.
Component: unit tests in the pipelines-test container. No database: nothing here connects.
Used by: `just test`.
Uses: plumber.cli; env vars PLUMBER_TENANTS_DIR and PLUMBER_DEFAULTS_FILE (monkeypatched).
"""

import pytest
from conftest import CONFIG_DIR

import plumber.cli as cli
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
    assert "registered sources: api_football, football_data" in out
    for command in ("acquire", "ingest", "refresh", "dbt"):
        assert main([command, "all"]) == 0
        assert "nothing to do" in capsys.readouterr().out


def test_tenant_without_sources(tenants_dir, capsys):
    (tenants_dir / "quiet_tenant.yaml").write_text("id: quiet_tenant\nname: Quiet\n",
                                                   encoding="utf-8")
    assert main(["tenants"]) == 0
    assert "quiet_tenant" in capsys.readouterr().out
    # No sources enabled: nothing is loaded or downloaded, and no warehouse connection is
    # attempted (the test container has no WAREHOUSE_* variables).
    assert main(["ingest", "quiet_tenant"]) == 0
    assert "no sources enabled, skipped" in capsys.readouterr().out
    assert main(["acquire", "quiet_tenant"]) == 0
    assert "no enabled source with an acquisition step" in capsys.readouterr().out


def receipt(status, missing=0):
    gaps = [{"key": f"k{i}", "reason": "not returned by the provider"} for i in range(missing)]
    return {"status": status, "reason": "provider quota reserve reached" if status == "stopped"
            else "", "requests": 1, "scopes": {"expected": missing, "fetched": 0, "reused": 0,
                                               "missing": missing},
            "missing": gaps[:200], "receipt_path": "/cache/receipt.json"}


@pytest.mark.parametrize("status,code", [("complete", 0), ("complete_with_gaps", 0),
                                         ("blocked", 0), ("stopped", 1), ("interrupted", 1)])
def test_acquire_exit_code_follows_the_status(tenants_dir, capsys, monkeypatch, status, code):
    (tenants_dir / "fd_tenant.yaml").write_text(
        "id: fd_tenant\nname: FD\nsources:\n  football_data:\n    divisions: [XA]\n"
        "    seasons: [2026]\n    current_season: 2026\n", encoding="utf-8")
    monkeypatch.setattr(cli, "acquire_tenant_source", lambda *a, **k: receipt(status, 25))
    assert main(["acquire", "fd_tenant"]) == code
    out, err = capsys.readouterr()
    assert f"status {status}" in out
    # 25 gaps: 20 listed, the rest counted (scopes holds counts, the list is `missing`).
    assert out.count("  missing k") == 20 and "... 5 more in the receipt" in out
    assert ("error:" in err) == (code == 1)


def test_config_error_exits_2_without_echo(tenants_dir, capsys):
    secret = "pasted-secret-value-for-cli-test-0123456789"
    (tenants_dir / "bad_tenant.yaml").write_text(
        f"id: bad_tenant\nname: Bad\napi_key: {secret}\n", encoding="utf-8")
    assert main(["tenants"]) == 2
    err = capsys.readouterr().err
    assert "api_key" in err and secret not in err
