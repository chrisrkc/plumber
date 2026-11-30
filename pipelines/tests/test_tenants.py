"""Tests for tenant config: defaults, overrides, validation and safe error messages.

What: checks plumber/tenants.py: the committed defaults and template are valid; tenant files
    are merged over the defaults with the right precedence (tenant wins, mappings merge,
    lists replace); schema names are <id>_<layer> for the medallion layers only; bad files
    are rejected (ids, file names, unknown keys, unknown sources, bad timezone, non-EUR
    currency) and no error message echoes a value, so a pasted secret never reaches a log; an
    empty tenants folder is valid; a tenant with no sources is valid.
Why: the tenant id becomes part of Postgres schema names and tenant files are private
    (docs/adr/0005-multi-tenancy.md, docs/adr/0012-medallion-schemas.md,
    docs/adr/0013-tenant-defaults-and-onboarding.md).
Component: unit tests in the pipelines-test container. No database needed.
Used by: `just test` -> `docker compose run --rm --build pipelines-test`.
Uses: plumber.tenants, plumber.sources; the synthetic fixture source and tenants
    (conftest.py); config/defaults.yaml and config/tenant.template.yaml; pytest's tmp_path.
"""

from pathlib import Path

import pytest
from conftest import CONFIG_DIR, FIXTURE_TENANTS_DIR

from plumber.sources import SecretEnvName, SourceConfig, SourceRegistry, SourceSpec, TableSpec
from plumber.tenants import (
    LAYERS,
    PlatformDefaults,
    TenantConfigError,
    build_tenant,
    deep_merge,
    load_defaults,
    load_tenant,
    load_tenants,
)

# A minimal valid tenant file; {id} is filled in per test.
VALID = """\
id: {id}
name: Test tenant
timezone: Europe/Dublin
sources:
  synthetic:
    seed: 7
    items: 5
    days: 10
    start_date: 2025-01-01
"""


def write(directory: Path, filename: str, text: str) -> Path:
    path = directory / filename
    path.write_text(text, encoding="utf-8")
    return path


def load_one(tmp_path, text, registry, defaults, name="acme_test"):
    write(tmp_path, f"{name}.yaml", text)
    return load_tenant(name, tmp_path, defaults, registry)


# --- committed config --------------------------------------------------------------------


def test_committed_defaults_are_valid(empty_registry):
    # Valid with the production registry (no sources), as the image loads it.
    defaults = load_defaults(CONFIG_DIR / "defaults.yaml", registry=empty_registry)
    assert defaults.currency == "EUR"
    assert defaults.source_defaults == {}


def test_template_is_valid_with_no_sources(tmp_path, empty_registry):
    defaults = load_defaults(CONFIG_DIR / "defaults.yaml", registry=empty_registry)
    text = (CONFIG_DIR / "tenant.template.yaml").read_text(encoding="utf-8")
    write(tmp_path, "your_tenant_id.yaml", text)
    tenant = load_tenant("your_tenant_id", tmp_path, defaults, empty_registry)
    assert tenant.sources == {}
    assert tenant.timezone == defaults.timezone


def test_fixture_tenants_are_valid(synthetic_registry, defaults):
    tenants = load_tenants(FIXTURE_TENANTS_DIR, defaults, synthetic_registry)
    assert set(tenants) == {"smoke_alpha", "smoke_beta"}
    seeds = {t.sources["synthetic"].seed for t in tenants.values()}
    assert len(seeds) == 2, "fixture tenants need different synthetic data"
    # smoke_beta sets no timezone, so it takes the platform default.
    assert tenants["smoke_beta"].timezone == defaults.timezone
    assert tenants["smoke_alpha"].timezone == "Europe/Dublin"


def test_schedule_defaults_merge_with_tenant_overrides(tmp_path, synthetic_registry, defaults):
    tenant = load_one(tmp_path, VALID.format(id="acme_test"), synthetic_registry, defaults)
    assert tenant.schedule == defaults.schedule and not tenant.schedule.enabled
    text = VALID.format(id="acme_test") + 'schedule:\n  cron: "0 18 * * 2,5"\n'
    tenant = load_one(tmp_path, text, synthetic_registry, defaults)
    # The mapping merges: cron from the tenant, enabled still the (stopped) default.
    assert (tenant.schedule.cron, tenant.schedule.enabled) == ("0 18 * * 2,5", False)


@pytest.mark.parametrize("cron", ["daily", "0 6 * *", "0 6 * * * *", "0 6 * * 1;rm"])
def test_bad_cron_is_rejected(tmp_path, synthetic_registry, defaults, cron):
    text = VALID.format(id="acme_test") + f'schedule:\n  cron: "{cron}"\n'
    with pytest.raises(TenantConfigError, match="schedule.cron"):
        load_one(tmp_path, text, synthetic_registry, defaults)


# --- zero tenants, zero sources ------------------------------------------------------------


def test_empty_folder_means_no_tenants(tmp_path, empty_registry):
    defaults = PlatformDefaults()
    (tmp_path / "README.md").write_text("not a tenant", encoding="utf-8")
    assert load_tenants(tmp_path, defaults, empty_registry) == {}


def test_missing_folder_is_an_error(tmp_path, empty_registry):
    with pytest.raises(TenantConfigError, match="not found"):
        load_tenants(tmp_path / "nope", PlatformDefaults(), empty_registry)


@pytest.mark.parametrize("sources", ["", "sources: {}\n", "sources:\n"])
def test_tenant_without_sources(tmp_path, empty_registry, sources):
    text = f"id: acme_test\nname: Acme\n{sources}"
    tenant = load_one(tmp_path, text, empty_registry, PlatformDefaults())
    assert tenant.sources == {} and tenant.enabled_sources == {}


def test_unregistered_source_is_rejected(tmp_path, empty_registry):
    # A source block naming a source the registry doesn't have is refused.
    with pytest.raises(TenantConfigError, match="no source module is registered"):
        load_one(tmp_path, VALID.format(id="acme_test"), empty_registry, PlatformDefaults())


# --- schema names and layers ----------------------------------------------------------------


def test_schema_names_are_medallion(tmp_path, synthetic_registry, defaults):
    tenant = load_one(tmp_path, VALID.format(id="acme_test"), synthetic_registry, defaults)
    assert LAYERS == ("bronze", "silver", "gold")
    assert [tenant.schema(layer) for layer in LAYERS] == [
        "acme_test_bronze", "acme_test_silver", "acme_test_gold"
    ]
    for old in ("raw", "staging", "intermediate", "marts", "audit"):
        with pytest.raises(ValueError, match="unknown layer"):
            tenant.schema(old)


# --- precedence --------------------------------------------------------------------------


def test_deep_merge_precedence():
    base = {"a": 1, "nested": {"x": 1, "y": 2}, "items": [1, 2, 3]}
    override = {"a": 2, "nested": {"y": 3}, "items": [9]}
    assert deep_merge(base, override) == {"a": 2, "nested": {"x": 1, "y": 3}, "items": [9]}
    assert base["nested"] == {"x": 1, "y": 2}, "inputs are not modified"


class ListConfig(SourceConfig):
    """A test-only source config with a list and a nested mapping."""

    codes: list[str] = []
    paging: dict[str, int] = {}
    token_env: SecretEnvName | None = None


LIST_SOURCE = SourceSpec(
    name="listy", description="test", config_model=ListConfig,
    tables=(TableSpec("rows", primary_key=("id",)),), build=lambda c, ctx: None,
)


def test_tenant_overrides_defaults(tmp_path):
    registry = SourceRegistry([LIST_SOURCE])
    defaults = PlatformDefaults.model_validate({
        "timezone": "Europe/Paris",
        "source_defaults": {"listy": {"codes": ["a", "b"], "paging": {"size": 10, "max": 5}}},
    })
    text = """\
id: acme_test
name: Acme
sources:
  listy:
    codes: [z]
    paging: {max: 9}
"""
    tenant = load_one(tmp_path, text, registry, defaults)
    cfg = tenant.sources["listy"]
    assert tenant.timezone == "Europe/Paris", "default applies when the tenant is silent"
    assert cfg.codes == ["z"], "a tenant list replaces the default list"
    assert cfg.paging == {"size": 10, "max": 9}, "mappings merge key by key"


def test_source_defaults_never_enable_a_source(tmp_path):
    registry = SourceRegistry([LIST_SOURCE])
    defaults = PlatformDefaults.model_validate({"source_defaults": {"listy": {"codes": ["a"]}}})
    tenant = load_one(tmp_path, "id: acme_test\nname: Acme\n", registry, defaults)
    assert tenant.sources == {}


def test_explicit_timezone_beats_default(tmp_path, synthetic_registry):
    defaults = PlatformDefaults(timezone="UTC")
    tenant = load_one(tmp_path, VALID.format(id="acme_test"), synthetic_registry, defaults)
    assert tenant.timezone == "Europe/Dublin"


def test_disabled_source_is_kept_but_not_enabled(tmp_path, synthetic_registry, defaults):
    text = VALID.format(id="acme_test") + "    enabled: false\n"
    tenant = load_one(tmp_path, text, synthetic_registry, defaults)
    assert "synthetic" in tenant.sources
    assert tenant.enabled_sources == {}


def test_defaults_for_unregistered_source_are_rejected(tmp_path, empty_registry):
    path = write(tmp_path, "defaults.yaml", "source_defaults:\n  nosuch: {a: 1}\n")
    with pytest.raises(TenantConfigError, match="unregistered"):
        load_defaults(path, registry=empty_registry)


def test_defaults_reject_tenant_only_keys(tmp_path, empty_registry):
    path = write(tmp_path, "defaults.yaml", "id: someone\n")
    with pytest.raises(TenantConfigError, match="id"):
        load_defaults(path, registry=empty_registry)


# --- validation ---------------------------------------------------------------------------


# Uppercase, leading digit, too short (1 char), hyphen, space, reserved pg_ prefix,
# too long (32 chars; max is 31), and an SQL-injection-looking id.
@pytest.mark.parametrize(
    "bad_id",
    ["Acme", "1acme", "a", "acme-test", "acme test", "pg_acme", "a" * 32, "acme;drop"],
)
def test_bad_tenant_ids_are_rejected(tmp_path, synthetic_registry, defaults, bad_id):
    write(tmp_path, "t.yaml", VALID.format(id=f'"{bad_id}"'))
    with pytest.raises(TenantConfigError):
        load_tenants(tmp_path, defaults, synthetic_registry)


def test_file_name_must_match_id(tmp_path, synthetic_registry, defaults):
    write(tmp_path, "other.yaml", VALID.format(id="acme_test"))
    with pytest.raises(TenantConfigError, match="must match"):
        load_tenants(tmp_path, defaults, synthetic_registry)


def test_unknown_timezone_is_rejected(tmp_path, synthetic_registry, defaults):
    text = VALID.format(id="acme_test").replace("Europe/Dublin", "Mars/Olympus")
    with pytest.raises(TenantConfigError, match="timezone"):
        load_one(tmp_path, text, synthetic_registry, defaults)


# Only EUR is supported (ADR 0011).
@pytest.mark.parametrize("currency", ["GBP", "USD", "eur"])
def test_unsupported_currency_is_rejected(tmp_path, synthetic_registry, defaults, currency):
    text = VALID.format(id="acme_test").replace(
        "timezone: Europe/Dublin", f"timezone: Europe/Dublin\ncurrency: {currency}"
    )
    with pytest.raises(TenantConfigError, match="currency"):
        load_one(tmp_path, text, synthetic_registry, defaults)


def test_source_settings_are_typed(tmp_path, synthetic_registry, defaults):
    text = VALID.format(id="acme_test").replace("items: 5", "items: 0")
    with pytest.raises(TenantConfigError, match=r"sources\.synthetic\.items"):
        load_one(tmp_path, text, synthetic_registry, defaults)


def test_unknown_tenant(tmp_path, synthetic_registry, defaults):
    write(tmp_path, "acme_test.yaml", VALID.format(id="acme_test"))
    with pytest.raises(TenantConfigError, match="unknown tenant"):
        load_tenant("nobody", tmp_path, defaults, synthetic_registry)


# --- secrets are never stored or echoed ----------------------------------------------------

SECRET = "pasted-secret-value-for-tests-0123456789"


def test_unknown_top_level_key_is_rejected_without_its_value(tmp_path, synthetic_registry, defaults):
    # extra="forbid": a secret pasted under a new key is an error, not ignored, and the
    # message names the key only.
    text = VALID.format(id="acme_test") + f"api_key: {SECRET}\n"
    with pytest.raises(TenantConfigError) as info:
        load_one(tmp_path, text, synthetic_registry, defaults)
    assert "api_key" in str(info.value)
    assert SECRET not in str(info.value)


def test_unknown_source_key_is_rejected_without_its_value(tmp_path, synthetic_registry, defaults):
    text = VALID.format(id="acme_test") + f"    password: {SECRET}\n"
    with pytest.raises(TenantConfigError) as info:
        load_one(tmp_path, text, synthetic_registry, defaults)
    assert "sources.synthetic.password" in str(info.value)
    assert SECRET not in str(info.value)


def test_secret_value_in_env_name_field_is_rejected_without_echo(tmp_path):
    # A typed secret reference accepts an environment variable *name* only.
    registry = SourceRegistry([LIST_SOURCE])
    good = "id: acme_test\nname: Acme\nsources:\n  listy:\n    token_env: PROVIDER_TOKEN\n"
    assert load_one(tmp_path, good, registry, PlatformDefaults()).sources["listy"].token_env == (
        "PROVIDER_TOKEN"
    )
    bad = good.replace("PROVIDER_TOKEN", SECRET)
    with pytest.raises(TenantConfigError) as info:
        load_one(tmp_path, bad, registry, PlatformDefaults())
    assert "token_env" in str(info.value)
    assert SECRET not in str(info.value)


def test_yaml_errors_do_not_echo_the_file(tmp_path, synthetic_registry, defaults):
    text = f"id: acme_test\nname: Acme\ntoken: {SECRET}: [unclosed\n"
    with pytest.raises(TenantConfigError) as info:
        load_one(tmp_path, text, synthetic_registry, defaults)
    assert "invalid YAML at line 3" in str(info.value)
    assert SECRET not in str(info.value)


def test_legitimate_parameter_names_are_not_blocked(tmp_path):
    # No heuristic secret scanning of names: a source may declare a setting called
    # `token_count` or `key_column` and use it normally.
    class NamesConfig(SourceConfig):
        token_count: int = 0
        key_column: str = "id"

    spec = SourceSpec(
        name="named", description="test", config_model=NamesConfig,
        tables=(TableSpec("rows", primary_key=("id",)),), build=lambda c, ctx: None,
    )
    text = "id: acme_test\nname: Acme\nsources:\n  named:\n    token_count: 3\n    key_column: ref\n"
    tenant = load_one(tmp_path, text, SourceRegistry([spec]), PlatformDefaults())
    assert tenant.sources["named"].token_count == 3


def test_build_tenant_from_mapping(synthetic_registry):
    data = {"id": "acme_test", "name": "Acme",
            "sources": {"synthetic": {"seed": 1, "items": 2, "days": 3, "start_date": "2025-01-01"}}}
    tenant = build_tenant(data, PlatformDefaults(), synthetic_registry)
    assert tenant.enabled_sources["synthetic"].items == 2


def test_config_models_are_strict():
    with pytest.raises(ValueError):
        ListConfig.model_validate({"unknown": 1})
