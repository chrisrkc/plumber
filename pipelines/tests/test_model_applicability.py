"""Model applicability: dbt models run only for tenants that enable every source they read.

What: unit tests for ADR 0020 (plumber/transform.py, transform/macros/plumber_applicability.sql,
    the gated Bronze source declarations, plumber/definitions.py):
    - dbt_vars carries the tenant's enabled source names; model_requirements refuses a model
      without a declaration; applicable_models is a subset test.
    - The static manifest built in the image (plumber_sources '*') declares every model, and
      each declaration equals the sources the model reads, directly or through its parents.
    - Real `dbt parse` per source set (production and fixture projects): exactly the
      applicable models are enabled, the same set Python computes; every enabled model and test
      depends only on enabled nodes and enabled sources; disabled sources are not declared.
      A model that reads a source it doesn't declare fails at parse. The conformed football
      models need all three football sources: any two leave them disabled and keep the enabled
      sources' own models.
    - Dagster: no tenants, or tenants to which no model applies, give no dbt assets; a code
      location with one tenant per source only selects the models that apply to someone;
      a run for a tenant to which no model applies never calls dbt, and a run whose dbt build
      materializes only some models succeeds (model outputs are optional), checked by
      materializing the real dagster-dbt multi-asset with a stub dbt CLI; the three-source
      group depends on exactly its three ingest assets and never calls dbt for a tenant with
      only two of them.
Why: a tenant has Bronze tables only for its enabled sources; models and tests of other
    sources must not run, query or create anything for it (docs/adr/0020-model-applicability.md).
Component: unit tests in the pipelines-test container (runs dbt parse; no database).
Used by: `just test`.
Uses: plumber.transform, plumber.definitions; the production and fixture dbt projects (with
    their static manifests built by pipelines/Dockerfile); conftest fixtures.
"""

import json
import os
import shutil
import subprocess
from pathlib import Path

import dagster as dg
import pytest
from conftest import FIXTURE_TRANSFORM_DIR, PRODUCTION_TRANSFORM_DIR
from dagster_dbt import DbtCliResource

from plumber.definitions import build_definitions, dbt_models_asset, tenant_models
from plumber.tenants import PlatformDefaults, build_tenant
from plumber.transform import (
    ModelDeclarationError,
    applicable_models,
    dbt_vars,
    load_manifest,
    model_requirements,
)

PRODUCTION_SOURCES = {"api_football", "football_data", "reference"}
PARSE_ENV = {"WAREHOUSE_HOST": "unused", "WAREHOUSE_DB": "unused", "WAREHOUSE_USER": "unused",
             "DBT_ENV_SECRET_WAREHOUSE_PASSWORD": "unused"}
FD = {"divisions": ["XA"], "seasons": [2026], "current_season": 2026,
      "base_url": "http://provider.invalid/mmz4281"}
SYN = {"seed": 1, "items": 2, "days": 3, "start_date": "2025-01-01"}


def static_manifest(project: Path) -> dict:
    return load_manifest(project / "target" / "manifest.json")


def parse(project: Path, tmp_path: Path, sources, tenant: str = "parse_test") -> dict:
    """`dbt parse` of a copy of `project` with the given plumber_sources; the manifest."""
    work = tmp_path / f"p{len(list(tmp_path.iterdir()))}"
    shutil.copytree(project, work, ignore=shutil.ignore_patterns("target", "logs"))
    value = sources if sources == "*" else sorted(sources)
    result = subprocess.run(
        ["dbt", "parse", "--project-dir", str(work), "--no-partial-parse", "--quiet",
         "--target-path", str(work / "target"), "--log-path", str(work / "logs"),
         "--vars", json.dumps({"tenant": tenant, "plumber_sources": value})],
        env={**os.environ, **PARSE_ENV}, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise AssertionError(f"dbt parse failed: {result.stdout[-2000:]}{result.stderr[-2000:]}")
    return load_manifest(work / "target" / "manifest.json")


def transitive_sources(manifest: dict, uid: str) -> set[str]:
    nodes, sources = manifest["nodes"], manifest["sources"]
    seen, stack, found = set(), [uid], set()
    while stack:
        current = stack.pop()
        for dep in nodes[current]["depends_on"]["nodes"]:
            if dep in sources:
                found.add(sources[dep]["source_name"])
            elif dep in nodes and dep not in seen:
                seen.add(dep)
                stack.append(dep)
    return found


# --- Python helpers ------------------------------------------------------------------------


def test_dbt_vars_carry_the_enabled_sources(synthetic_registry):
    tenant = build_tenant({"id": "two_sources", "name": "T",
                           "sources": {"synthetic": SYN, "football_data": FD}},
                          PlatformDefaults(), synthetic_registry)
    assert json.loads(dbt_vars(tenant)) == {"tenant": "two_sources",
                                            "plumber_sources": ["football_data", "synthetic"]}
    quiet = build_tenant({"id": "quiet_tenant", "name": "Q"}, PlatformDefaults(), synthetic_registry)
    assert json.loads(dbt_vars(quiet))["plumber_sources"] == []


def test_a_model_without_a_declaration_is_refused():
    manifest = {"nodes": {"model.p.a": {"resource_type": "model", "name": "a",
                                        "config": {"meta": {}}}}}
    with pytest.raises(ModelDeclarationError, match="plumber_model"):
        model_requirements(manifest)
    manifest["nodes"]["model.p.a"]["config"]["meta"] = {"plumber": {"requires_sources": "x"}}
    with pytest.raises(ModelDeclarationError):
        model_requirements(manifest)


def test_applicable_models_is_a_subset_test():
    req = {"a": frozenset({"x"}), "b": frozenset({"x", "y"}), "c": frozenset()}
    assert applicable_models(req, ["x"]) == {"a", "c"}
    assert applicable_models(req, ["x", "y", "z"]) == {"a", "b", "c"}
    assert applicable_models(req, []) == {"c"}


# --- static manifests ----------------------------------------------------------------------


@pytest.mark.parametrize("project", [PRODUCTION_TRANSFORM_DIR, FIXTURE_TRANSFORM_DIR])
def test_every_model_declares_exactly_the_sources_it_reads(project):
    manifest = static_manifest(project)
    requirements = model_requirements(manifest)
    assert requirements
    for uid, required in requirements.items():
        assert required == transitive_sources(manifest, uid), uid


def test_production_ships_silver_only_and_reads_only_registered_sources():
    manifest = static_manifest(PRODUCTION_TRANSFORM_DIR)
    models = [n for n in manifest["nodes"].values() if n["resource_type"] == "model"]
    assert {n["fqn"][1] for n in models} == {"silver"}  # no production Gold (Phase 3)
    assert set().union(*model_requirements(manifest).values()) == PRODUCTION_SOURCES


# --- real dbt parse per source set ---------------------------------------------------------


def assert_consistent(manifest: dict, enabled: set[str]) -> set[str]:
    nodes, sources = manifest["nodes"], manifest["sources"]
    assert {s["source_name"] for s in sources.values()} <= enabled
    live = {uid for uid, n in nodes.items() if n["config"].get("enabled", True)}
    for uid in live:
        node = nodes[uid]
        for dep in node["depends_on"]["nodes"]:
            assert dep in live or dep in sources, (node["name"], dep)
    return {uid for uid in live if nodes[uid]["resource_type"] == "model"}


@pytest.mark.parametrize("sources", [[], ["api_football"], ["football_data"], ["reference"],
                                     ["api_football", "football_data"], ["api_football", "reference"],
                                     ["football_data", "reference"],
                                     ["api_football", "football_data", "reference"]])
def test_dbt_enables_exactly_the_applicable_production_models(sources, tmp_path):
    manifest = parse(PRODUCTION_TRANSFORM_DIR, tmp_path, sources)
    enabled_models = assert_consistent(manifest, set(sources))
    expected = applicable_models(model_requirements(static_manifest(PRODUCTION_TRANSFORM_DIR)), sources)
    assert enabled_models == expected
    for uid in enabled_models:
        assert transitive_sources(manifest, uid) <= set(sources)


# The persisted audit tables of one audit set (models/silver/audit/): two views (assessments,
# population members) and the six tables of catalogue models 42-47, one copy per required-source
# set (ADR 0022: no optional-source branch; each audit dataset belongs to exactly one set).
AUDIT_TABLES = ("assessments", "population_members", "populations", "coverage", "entries",
                "entry_lineage", "rule_impact", "dataset_impact")
AUDIT_SETS = {"ref": {"reference"}, "api": {"api_football"}, "fd": {"football_data"},
              "api_ref": {"api_football", "reference"}, "fd_ref": {"football_data", "reference"},
              "api_fd_ref": {"api_football", "football_data", "reference"}}


def audit_models(s: str) -> set[str]:
    return {f"slv_audit__{s}__{t}" for t in AUDIT_TABLES}


CONFORMED = {"slv_football__competition_scopes", "slv_football__team_crosswalk",
             "slv_football__fixture_link_history", "slv_football__fixture_links",
             "slv_football__fixtures", "slv_football__played_scores",
             "slv_football__official_results", "slv_lineage__football_contributors",
             "slv_football__team_stat_comparisons", "slv_football__structural_pairs"} | audit_models("api_fd_ref")


@pytest.mark.parametrize("sources", [["api_football", "football_data"], ["api_football", "reference"],
                                     ["football_data", "reference"],
                                     ["api_football", "football_data", "reference"]])
def test_conformed_models_need_all_three_sources_and_source_models_stay(sources, tmp_path):
    """The conformed football models read API-Football, Football-Data and the reference
    registers; with any two of them they are disabled (no ref to a missing relation), and the
    enabled sources' own models are still built."""
    manifest = parse(PRODUCTION_TRANSFORM_DIR, tmp_path, sources)
    enabled = {manifest["nodes"][uid]["name"] for uid in assert_consistent(manifest, set(sources))}
    static = static_manifest(PRODUCTION_TRANSFORM_DIR)
    requirements = {static["nodes"][uid]["name"]: req for uid, req in model_requirements(static).items()}
    assert CONFORMED <= set(requirements)
    assert all(requirements[m] == {"api_football", "football_data", "reference"} for m in CONFORMED)
    if len(sources) == 3:
        assert CONFORMED <= enabled
    else:
        assert not (CONFORMED & enabled)
    for source in sources:
        prefix = "slv_" + source + "__"
        assert any(m.startswith(prefix) for m in enabled), source


# Participation, measurement, event and rollup models (api_football + reference), the
# Football-Data registered values (football_data + reference) and the registry field rules
# (reference only): each declares exactly the sources it genuinely needs.
API_REF = {"slv_football__player_participation", "slv_football__player_roles",
           "slv_football__player_team_seasons", "slv_football__team_measurements",
           "slv_football__player_measurements", "slv_football__event_observations",
           "slv_football__event_feeds", "slv_football__team_event_counts",
           "slv_football__player_event_counts", "slv_football__card_candidates",
           "slv_football__team_rollup_comparisons", "slv_lineage__player_contributors",
           "slv_research__event_count_variants", "slv_research__null_zero_variants",
           "slv_football__fixture_use_context", "slv_football__team_shot_cohorts",
           "slv_lineage__player_parents"} | audit_models("api_ref")
FD_REF = {"slv_football__fd_value_uses", "slv_lineage__fd_values_contributors"} | audit_models("fd_ref")
REF_ONLY = {"slv_football__registry_fields", "slv_lineage__registry_contributors",
            "slv_football__registry_field_sets", "slv_lineage__registry_parents"} | audit_models("ref")
API_ONLY_DERIVED = {"slv_api_football__event_version_matches", "slv_lineage__api_contributors"} | audit_models("api")
FD_ONLY_DERIVED = {"slv_lineage__fd_contributors"} | audit_models("fd")


@pytest.mark.parametrize("sources", [["api_football"], ["reference"], ["api_football", "reference"],
                                     ["football_data", "reference"], ["api_football", "football_data"],
                                     ["api_football", "football_data", "reference"]])
def test_participation_and_registry_models_need_exactly_their_sources(sources, tmp_path):
    manifest = parse(PRODUCTION_TRANSFORM_DIR, tmp_path, sources)
    enabled = {manifest["nodes"][uid]["name"] for uid in assert_consistent(manifest, set(sources))}
    static = static_manifest(PRODUCTION_TRANSFORM_DIR)
    requirements = {static["nodes"][uid]["name"]: req for uid, req in model_requirements(static).items()}
    for group, needed in ((API_REF, {"api_football", "reference"}), (FD_REF, {"football_data", "reference"}),
                          (REF_ONLY, {"reference"}), (API_ONLY_DERIVED, {"api_football"}),
                          (FD_ONLY_DERIVED, {"football_data"})):
        assert group <= set(requirements)
        assert all(requirements[m] == needed for m in group), group
        if needed <= set(sources):
            assert group <= enabled
        else:
            assert not (group & enabled)


def test_the_api_reference_group_depends_on_exactly_its_two_ingest_assets(synthetic_registry):
    full = tenant(synthetic_registry, "api_ref", {"api_football": API, "reference": {}})
    defs = build_definitions({full.id: full}, synthetic_registry, PRODUCTION_TRANSFORM_DIR)
    groups = {a.node_def.name: a for a in defs.assets if a.node_def.name.startswith("dbt_models")}
    assert sorted(groups) == ["dbt_models__api_football", "dbt_models__api_football__reference",
                              "dbt_models__reference"]
    assert {k.path[-1] for k in groups["dbt_models__api_football__reference"].keys} == API_REF
    graph = defs.resolve_asset_graph()
    parents = {p for k in groups["dbt_models__api_football__reference"].keys for p in graph.get(k).parent_keys}
    # direct ingest parents only of the sources it declares; reference rows arrive through the
    # reference group's Silver models (and API rows through the API group's), never another source
    ingest = {p.path[0] for p in parents if p.path[0] not in ("silver", "gold")}
    upstream = {p.path[-1] for p in parents if p.path[0] == "silver"} - API_REF
    assert ingest and ingest <= {"api_football", "reference"}
    assert any(m.startswith("slv_reference__") for m in upstream)
    assert any(m.startswith("slv_api_football__") for m in upstream)
    assert all(m.startswith(("slv_reference__", "slv_api_football__")) or m in REF_ONLY for m in upstream), upstream


@pytest.mark.parametrize("sources", [[], ["api_football"], ["football_data"], ["reference"],
                                     ["api_football", "football_data"], ["api_football", "reference"],
                                     ["football_data", "reference"],
                                     ["api_football", "football_data", "reference"]])
def test_each_audit_set_needs_exactly_its_sources(sources, tmp_path):
    """The persisted audit tables exist once per required-source set; a tenant gets exactly the
    sets whose sources it enables (an API-only tenant: the API set; all three: all six), never
    a set reading a source it lacks."""
    manifest = parse(PRODUCTION_TRANSFORM_DIR, tmp_path, sources)
    enabled = {manifest["nodes"][uid]["name"] for uid in assert_consistent(manifest, set(sources))}
    static = static_manifest(PRODUCTION_TRANSFORM_DIR)
    requirements = {static["nodes"][uid]["name"]: req for uid, req in model_requirements(static).items()}
    assert {m for m in requirements if m.startswith("slv_audit__")} == set().union(*map(audit_models, AUDIT_SETS))
    for s, needed in AUDIT_SETS.items():
        assert all(requirements[m] == needed for m in audit_models(s)), s
        if needed <= set(sources):
            assert audit_models(s) <= enabled, s
        else:
            assert not (audit_models(s) & enabled), s


@pytest.mark.parametrize("sources", [["synthetic"], ["synthetic", "reference"], ["football_data"]])
def test_fixture_project_too(sources, tmp_path):
    manifest = parse(FIXTURE_TRANSFORM_DIR, tmp_path, sources)
    enabled_models = assert_consistent(manifest, set(sources))
    expected = applicable_models(model_requirements(static_manifest(FIXTURE_TRANSFORM_DIR)), sources)
    assert enabled_models == expected


def test_reading_an_undeclared_source_fails_at_parse(tmp_path):
    work = tmp_path / "bad"
    shutil.copytree(PRODUCTION_TRANSFORM_DIR, work, ignore=shutil.ignore_patterns("target", "logs"))
    (work / "models" / "silver" / "bad_model.sql").write_text(
        "{{ plumber_model(requires_sources=['football_data']) }}\n"
        "select * from {{ source('api_football', 'versions') }}\n")
    with pytest.raises(AssertionError, match="disabled"):
        parse(work, tmp_path, ["football_data"])


def test_missing_var_fails_loudly(tmp_path):
    work = tmp_path / "novar"
    shutil.copytree(PRODUCTION_TRANSFORM_DIR, work, ignore=shutil.ignore_patterns("target", "logs"))
    result = subprocess.run(
        ["dbt", "parse", "--project-dir", str(work), "--no-partial-parse", "--quiet",
         "--target-path", str(work / "target"), "--log-path", str(work / "logs"),
         "--vars", json.dumps({"tenant": "parse_test"})],
        env={**os.environ, **PARSE_ENV}, capture_output=True, text=True, check=False)
    assert result.returncode != 0


# --- Dagster -------------------------------------------------------------------------------


def tenant(registry, tid, sources):
    return build_tenant({"id": tid, "name": tid, "sources": sources}, PlatformDefaults(), registry)


def dbt_keys(defs) -> set[tuple]:
    return {tuple(k.path) for k in defs.resolve_asset_graph().get_all_asset_keys()
            if k.path[0] in ("silver", "gold")}


def test_zero_tenants_or_unrelated_tenants_give_no_dbt_assets(synthetic_registry):
    defs = build_definitions({}, synthetic_registry, PRODUCTION_TRANSFORM_DIR)
    assert list(defs.assets or []) == [] and not list(defs.jobs or [])
    assert list(defs.schedules or []) == []
    syn = tenant(synthetic_registry, "syn_only", {"synthetic": SYN})
    defs = build_definitions({syn.id: syn}, synthetic_registry, PRODUCTION_TRANSFORM_DIR)
    assert dbt_keys(defs) == set()  # no production model reads `synthetic`


def test_only_models_that_apply_to_some_tenant_become_assets(synthetic_registry):
    fd = tenant(synthetic_registry, "fd_only", {"football_data": FD})
    defs = build_definitions({fd.id: fd}, synthetic_registry, PRODUCTION_TRANSFORM_DIR)
    keys = dbt_keys(defs)
    # the FD source models plus the FD source set's own derived lineage and audit set
    assert keys and all(k[1].startswith(("slv_football_data__", "slv_audit__fd__"))
                        or k[1] == "slv_lineage__fd_contributors" for k in keys)
    assert {k[1] for k in keys if k[1].startswith("slv_audit__")} == audit_models("fd")
    manifest = static_manifest(PRODUCTION_TRANSFORM_DIR)
    assert {k[1] for k in keys} == tenant_models(manifest, {fd.id: fd})[fd.id]


def test_one_dbt_group_per_required_source_set_in_one_pool(synthetic_registry, defaults):
    from conftest import FIXTURE_TENANTS_DIR

    from plumber.definitions import DBT_POOL
    from plumber.tenants import load_tenants

    tenants = load_tenants(FIXTURE_TENANTS_DIR, defaults, synthetic_registry)
    defs = build_definitions(tenants, synthetic_registry, FIXTURE_TRANSFORM_DIR)
    dbt_defs = [a for a in defs.assets if a.node_def.name.startswith("dbt_models")]
    names = sorted(a.node_def.name for a in dbt_defs)
    assert names == ["dbt_models__api_football", "dbt_models__football_data",
                     "dbt_models__reference", "dbt_models__synthetic"]
    assert {a.node_def.pool for a in dbt_defs} == {DBT_POOL}
    graph = defs.resolve_asset_graph()
    # The reference group depends only on the reference ingest asset, and so on.
    parents = {p.path[0] for k in dbt_defs[2].keys for p in graph.get(k).parent_keys
               if p.path[0] not in ("silver", "gold")}
    assert parents == {"reference"}


def test_a_run_skips_exactly_the_groups_whose_sources_the_tenant_lacks(synthetic_registry,
                                                                    duckdb_destination):
    """Real Dagster semantics: a tenant without a source skips that source's ingest outputs,
    which skips the dbt groups that need it; the other groups still run."""
    syn = tenant(synthetic_registry, "syn_only", {"synthetic": SYN})
    fd = tenant(synthetic_registry, "fd_only", {"football_data": FD})
    tenants = {t.id: t for t in (syn, fd)}
    defs = build_definitions(tenants, synthetic_registry, FIXTURE_TRANSFORM_DIR,
                             load=lambda tid: tenants[tid], destination=lambda: duckdb_destination)
    project_dir = FIXTURE_TRANSFORM_DIR
    calls.clear()
    groups.clear()
    result = dg.materialize(list(defs.assets), partition_key="syn_only",
                            resources={"dbt": StubDbt(project_dir=str(project_dir))})
    assert result.success
    # Only the synthetic group's dbt step ran; the football_data group was skipped.
    assert len(groups) == 1 and all(n.startswith(("slv_synthetic", "fct_synthetic")) for n in groups[0])
    skipped = {e.step_key for e in result.all_events if e.event_type_value == "STEP_SKIPPED"}
    assert skipped == {"dbt_models__football_data"}


class StubDbt(DbtCliResource):
    """Records the dbt arguments and the group's selected models, and materializes only the
    first selected model (as if dbt had built just that one)."""

    def cli(self, args, *, context=None, **kwargs):  # noqa: ARG002 - dagster-dbt signature
        # No explicit target_path: dagster-dbt then writes each invocation to its own
        # target/<op>-<run>-<id> folder, never over the static manifest the code location reads.
        assert kwargs.get("target_path") is None
        calls.append(list(args))
        selected = sorted(context.selected_asset_keys, key=lambda k: k.to_user_string())
        groups.append({k.path[-1] for k in selected})

        class _Invocation:
            def stream(self_inner):
                yield dg.MaterializeResult(asset_key=selected[0])
        return _Invocation()


calls: list[list[str]] = []
groups: list[set[str]] = []


def test_runs_build_only_what_applies_and_outputs_are_optional(synthetic_registry):
    from dagster_dbt import DbtProject

    fd = tenant(synthetic_registry, "fd_only", {"football_data": FD})
    syn = tenant(synthetic_registry, "syn_only", {"synthetic": SYN})
    tenants = {t.id: t for t in (fd, syn)}
    project = DbtProject(project_dir=str(PRODUCTION_TRANSFORM_DIR))
    partitions = dg.StaticPartitionsDefinition(sorted(tenants))
    asset = dbt_models_asset(project, partitions, load=lambda tid: tenants[tid],
                             select="slv_football_data__matches slv_football_data__match_versions "
                                    "slv_football_data__record_checks")
    resources = {"dbt": StubDbt(project_dir=project)}
    calls.clear()
    skipped = dg.materialize([asset], partition_key="syn_only", resources=resources)
    assert skipped.success and calls == []  # no model applies: dbt is never called
    assert skipped.get_asset_materialization_events() == []
    partial = dg.materialize([asset], partition_key="fd_only", resources=resources)
    assert partial.success  # one of three outputs materialized: the others are optional
    assert len(partial.get_asset_materialization_events()) == 1
    assert json.loads(calls[0][calls[0].index("--vars") + 1]) == {
        "tenant": "fd_only", "plumber_sources": ["football_data"]}


API = {"api_key_env": "UNUSED_KEY_ENV", "leagues": [1], "seasons": [2026], "current_season": 2026,
       "base_url": "http://provider.invalid/api"}


def test_the_three_source_group_depends_on_exactly_its_three_ingest_assets(synthetic_registry):
    full = tenant(synthetic_registry, "all_three", {"api_football": API, "football_data": FD,
                                                    "reference": {}})
    pair = tenant(synthetic_registry, "two_only", {"api_football": API, "football_data": FD})
    tenants = {t.id: t for t in (full, pair)}
    defs = build_definitions(tenants, synthetic_registry, PRODUCTION_TRANSFORM_DIR)
    groups = {a.node_def.name: a for a in defs.assets if a.node_def.name.startswith("dbt_models")}
    name = "dbt_models__api_football__football_data__reference"
    assert name in groups
    assert {k.path[-1] for k in groups[name].keys} == CONFORMED
    graph = defs.resolve_asset_graph()
    parents = {p.path[0] for k in groups[name].keys for p in graph.get(k).parent_keys
               if p.path[0] not in ("silver", "gold")}
    assert parents == {"api_football", "football_data", "reference"}
    manifest = static_manifest(PRODUCTION_TRANSFORM_DIR)
    applies = tenant_models(manifest, tenants)
    assert CONFORMED <= applies["all_three"] and not (CONFORMED & applies["two_only"])


def test_a_two_source_tenant_never_runs_dbt_for_the_three_source_group(synthetic_registry):
    from dagster_dbt import DbtProject

    full = tenant(synthetic_registry, "all_three", {"api_football": API, "football_data": FD,
                                                    "reference": {}})
    pair = tenant(synthetic_registry, "two_only", {"api_football": API, "football_data": FD})
    tenants = {t.id: t for t in (full, pair)}
    project = DbtProject(project_dir=str(PRODUCTION_TRANSFORM_DIR))
    partitions = dg.StaticPartitionsDefinition(sorted(tenants))
    asset = dbt_models_asset(project, partitions, load=lambda tid: tenants[tid],
                             select=" ".join(sorted(CONFORMED)))
    resources = {"dbt": StubDbt(project_dir=project)}
    calls.clear()
    skipped = dg.materialize([asset], partition_key="two_only", resources=resources)
    assert skipped.success and calls == [] and skipped.get_asset_materialization_events() == []
    ran = dg.materialize([asset], partition_key="all_three", resources=resources)
    assert ran.success and len(calls) == 1
    assert json.loads(calls[0][calls[0].index("--vars") + 1]) == {
        "tenant": "all_three", "plumber_sources": ["api_football", "football_data", "reference"]}
