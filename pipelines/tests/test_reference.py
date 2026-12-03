"""The private reference source and local acquisition (DuckDB stands in for Postgres).

What: copies the synthetic register states (scripts/smoke/fixtures/reference/, in the test
    image at /opt/plumber/fixtures/reference) into a throwaway reference root under tmp_path
    and checks:
    - local acquisition: no HTTP (the transport is never used), the offline guard is active,
      every file read is a ledger entry with its bytes as a blob; fetch() is refused for a
      local acquisition and read_local() for a provider one; Acquisition.kind is validated;
    - history: A -> A -> B -> A gives new / unchanged check (snapshots and records, no
      version) / changed, absent, new, a declaration change (schema version) / changed back,
      reappeared, absent, in order, with stable ids across replays; a manifest-only change
      versions only the declaration; a complete header-only register marks rows absent; a
      missing file, an invalid file, a register removed from the manifest or a register
      declared incomplete never does;
    - validation: duplicate row keys, ragged rows, empty keys, wrong headers, bad encoding,
      NUL bytes, malformed CSV, empty files and row/size limits make the file invalid or
      refused (never merged, truncated or dropped), with messages that echo no cell; an
      invalid manifest (unknown keys, YAML aliases or duplicate keys, wrong types, bad file
      names) reads no register;
    - isolation: a manifest naming another tenant is refused; another tenant's folder is never
      read; absolute, parent, hidden and nested names, symlinked folders and files and hard
      links are refused; the replay parser refuses another tenant's cached reads;
    - replay works offline with the reference root unset and the input gone; a disabled source
      or zero tenants needs no reference folder at all; limits can be tightened, not loosened.
Why: docs/adr/0019-local-reference-acquisition.md, docs/contracts/reference.md, ADRs 0016/0017.
Component: unit tests in the pipelines-test container (dev dependency dlt[duckdb]).
Used by: `just test`.
Uses: plumber.sources.reference, plumber.sources.local, plumber.sources.acquire, plumber.ingest;
    conftest helpers and the synthetic reference fixtures.
"""

import json
import os
import shutil
import socket
from datetime import UTC, datetime, timedelta
from pathlib import Path

import dlt
import pytest
from conftest import FIXTURES_DIR, TOY, FakeTime, Script, tenant_with

from plumber.definitions import build_definitions
from plumber.ingest import ingest_source, refresh_source, refresh_tenant
from plumber.sources import Acquisition, AcquisitionPolicy, SourceRegistry, SourceSpec
from plumber.sources.acquire import LocalRead, acquire_source, summary
from plumber.sources.cache import SourceCache
from plumber.sources.cached import TABLES, ResponseMeta
from plumber.sources.contract import SourceContractError
from plumber.sources.local import LocalInputError, TenantFolder, check_file_name
from plumber.sources.reference import (
    HARD_MAX_FILE_BYTES,
    HARD_MAX_ROWS,
    SOURCE,
    manifest_parser,
    register_parser,
)
from plumber.sources.registry import BUILTIN_SOURCE_MODULES, registry_from_modules
from plumber.tenants import PlatformDefaults, TenantConfigError, build_tenant

STATES = FIXTURES_DIR / "reference" / "states"
OTHER = FIXTURES_DIR / "reference" / "other_tenant"
TENANT = "smoke_alpha"
REGISTRY = SourceRegistry([SOURCE, TOY])
# A cell value that must never appear in any message, receipt or ledger reason.
SENTINEL = "SENTINEL_CELL_VALUE_42"
DAY0 = datetime(2026, 11, 1, tzinfo=UTC)


# --- helpers --------------------------------------------------------------------------------


def place(root: Path, state: str | None = None, files: dict | None = None,
          tenant: str = TENANT) -> Path:
    """Copy a fixture state (and/or extra files) into <root>/<tenant>/."""
    folder = root / tenant
    folder.mkdir(parents=True, exist_ok=True)
    if state:
        for path in sorted((STATES / state).iterdir()):
            shutil.copyfile(path, folder / path.name)
    for name, content in (files or {}).items():
        data = content.encode() if isinstance(content, str) else content
        (folder / name).write_bytes(data)
    return folder


def tenant(config=None, tenant_id=TENANT):
    return tenant_with(REGISTRY, {"reference": config or {}}, tenant_id)


def acquire(root, cache_dir, day=0, config=None, tenant_id=TENANT, script=None):
    t = tenant(config, tenant_id)
    cache = SourceCache(cache_dir, t.id, "reference")
    clock = FakeTime(DAY0 + timedelta(days=day))
    kwargs = {"transport": script.transport} if script else {}
    return acquire_source(SOURCE, t.sources["reference"], t.id, cache, reference_dir=root,
                          **kwargs, **clock.kwargs())


def replay(destination, tmp_path, tenant_id=TENANT, config=None):
    t = tenant(config, tenant_id)
    return ingest_source(t, SOURCE, t.sources["reference"], destination, str(tmp_path / "dlt"))


def query(destination, tmp_path, sql, tenant_id=TENANT):
    pipeline = dlt.pipeline(f"{tenant_id}_reference", destination=destination,
                            dataset_name=f"{tenant_id}_bronze",
                            pipelines_dir=str(tmp_path / "dlt"))
    with pipeline.sql_client() as client:
        return client.execute_sql(sql)


def changes(destination, tmp_path, record_type):
    rows = query(destination, tmp_path,
                 "select record_key, change, payload_hash from smoke_alpha_bronze.reference_versions "
                 f"where record_type = '{record_type}' order by observed_at, record_key, version_seq")
    return [(r[0], r[1]) for r in rows], rows


def ledger(cache_dir, tenant_id=TENANT):
    return SourceCache(cache_dir, tenant_id, "reference").read_ledger()[0]


def as_json(value):
    return json.loads(value) if isinstance(value, str) else value


@pytest.fixture
def root(tmp_path) -> Path:
    path = tmp_path / "reference"
    path.mkdir()
    return path


# --- registration and the generic contract --------------------------------------------------


def test_registered_as_a_local_cached_source():
    registry = registry_from_modules(BUILTIN_SOURCE_MODULES)
    spec = registry.get("reference")
    assert spec is SOURCE and spec.acquisition.kind == "local"
    assert spec.bronze_tables() == [f"reference_{t.name}" for t in TABLES]
    # The provider sources are unchanged: HTTP acquisitions.
    assert {s.name: s.acquisition.kind for s in registry.specs()} == {
        "api_football": "provider", "football_data": "provider", "reference": "local"}


def test_acquisition_kind_is_validated():
    with pytest.raises(SourceContractError):
        Acquisition(run=lambda c, ctx: None, policy=lambda c: None, parse=lambda m, b: None,
                    kind="filesystem")


def _local_spec(run):
    return SourceSpec(name="localtoy", description="t", config_model=TOY.config_model,
                      tables=TABLES, build=TOY.build,
                      acquisition=Acquisition(run=run, kind="local", parse=TOY.acquisition.parse,
                                              policy=lambda c: AcquisitionPolicy(0.0)))


def test_local_acquisition_cannot_send_http(cache_dir, root):
    from plumber.sources.acquire import Request

    spec = _local_spec(lambda config, ctx: ctx.fetch(Request("x", "https://x.invalid/", "k")))
    with pytest.raises(SourceContractError, match="cannot send HTTP"):
        acquire_source(spec, spec.config_model(keys=["a"]), TENANT,
                       SourceCache(cache_dir, TENANT, "localtoy"), reference_dir=root,
                       **FakeTime().kwargs())


def test_local_acquisition_runs_offline(cache_dir, root):
    from plumber.sources.network import OfflineError

    def sneaky(config, ctx):
        socket.create_connection(("provider.invalid", 80), timeout=1)

    spec = _local_spec(sneaky)
    with pytest.raises(OfflineError):
        acquire_source(spec, spec.config_model(keys=["a"]), TENANT,
                       SourceCache(cache_dir, TENANT, "localtoy"), reference_dir=root,
                       **FakeTime().kwargs())
    session = SourceCache(cache_dir, TENANT, "localtoy").sessions()
    assert session == []  # nothing was read, so no session was even opened


def test_provider_acquisition_cannot_read_local_files(cache_dir, root):
    place(root, "a")

    def run(config, ctx):
        ctx.read_local(LocalRead("manifest", "manifest.yaml", "manifest", 1000))

    spec = SourceSpec(name="toy", description="t", config_model=TOY.config_model,
                      tables=TABLES, build=TOY.build,
                      acquisition=Acquisition(run=run, policy=TOY.acquisition.policy,
                                              parse=TOY.acquisition.parse))
    with pytest.raises(SourceContractError, match="only through fetch"):
        acquire_source(spec, spec.config_model(keys=["a"]), TENANT,
                       SourceCache(cache_dir, TENANT, "toy"), transport=Script().transport,
                       **FakeTime().kwargs())


# --- acquisition, replay and history --------------------------------------------------------


def test_state_a_is_read_locally_and_replayed_as_arrived(cache_dir, root, duckdb_destination,
                                                         tmp_path):
    place(root, "a")
    script = Script()
    receipt = acquire(root, cache_dir, script=script)
    assert receipt["status"] == "complete" and receipt["acquisition_kind"] == "local"
    assert receipt["requests"] == 0 and receipt["local_reads"] == 3
    assert script.requests == []  # the HTTP transport was never used
    assert "local reads 3" in summary(receipt)
    entries = ledger(cache_dir)
    assert [(e["logical_key"], e["outcome"], e["url"]) for e in entries] == [
        ("manifest", "ok", "local:manifest.yaml"),
        ("register/codes", "ok", "local:codes.csv"),
        ("register/pairs", "ok", "local:pairs.csv")]
    assert all(e["http_status"] is None for e in entries)
    original = (STATES / "a" / "codes.csv").read_bytes()
    assert SourceCache(cache_dir, TENANT, "reference").read_blob(entries[1]["sha256"]) == original

    result = replay(duckdb_destination, tmp_path)
    assert not result.errors and result.receipt["missing_scopes"] == 0
    assert changes(duckdb_destination, tmp_path, "codes")[0] == [
        ("X1", "new"), ("X2", "new"), ("X3", "new")]
    assert changes(duckdb_destination, tmp_path, "pairs")[0] == [
        ('["P1","P2"]', "new"), ('["P1","P3"]', "new")]
    assert changes(duckdb_destination, tmp_path, "manifest")[0] == [
        ("codes", "new"), ("pairs", "new")]
    payloads = {as_json(p)["code"]: as_json(p) for (p,) in query(
        duckdb_destination, tmp_path,
        "select payload from smoke_alpha_bronze.reference_payloads where record_type = 'codes'")}
    # Every cell exactly as it arrived: no trimming, typing or newline changes.
    assert payloads["X2"] == {"code": "X2", "label": "Alpha, two", "note": "  padded  "}
    assert payloads["X3"]["note"] == "line1\nline2" and payloads["X3"]["label"] == "Gamma é"
    assert payloads["X1"]["note"] == ""


def test_a_a_b_a_history_and_stable_ids(cache_dir, root, duckdb_destination, tmp_path):
    for day, state in enumerate(["a", "a", "b", "a"]):
        place(root, state)
        assert acquire(root, cache_dir, day=day)["status"] == "complete"
    first = replay(duckdb_destination, tmp_path)
    assert not first.errors
    codes, rows = changes(duckdb_destination, tmp_path, "codes")
    assert codes == [("X1", "new"), ("X2", "new"), ("X3", "new"),
                     ("X1", "changed"), ("X2", "absent"), ("X4", "new"),
                     ("X1", "changed"), ("X2", "reappeared"), ("X4", "absent")]
    x1 = [r[2] for r in rows if r[0] == "X1"]
    assert x1[0] == x1[2] != x1[1]  # A -> B -> A: back to the first payload, as a new version
    assert changes(duckdb_destination, tmp_path, "pairs")[0] == [
        ('["P1","P2"]', "new"), ('["P1","P3"]', "new"),
        ('["P1","P2"]', "absent"), ('["P1","P3"]', "absent"),
        ('["P1","P2"]', "reappeared"), ('["P1","P3"]', "reappeared")]
    assert changes(duckdb_destination, tmp_path, "manifest")[0] == [
        ("codes", "new"), ("pairs", "new"), ("codes", "changed"), ("codes", "changed")]
    # The unchanged second run is a successful check: a snapshot and membership rows per
    # register, but no version.
    checks = query(duckdb_destination, tmp_path,
                   "select count(distinct snapshot_id) from smoke_alpha_bronze.reference_records "
                   "where record_type = 'codes' and record_key = 'X3'")
    assert checks == [(4,)]
    labels = [as_json(r[0])["schema_version"] for r in query(
        duckdb_destination, tmp_path,
        "select labels from smoke_alpha_bronze.reference_snapshots "
        "where logical_key = 'register/codes' order by fetched_at")]
    assert labels == ["1", "1", "2", "1"]
    ids = query(duckdb_destination, tmp_path,
                "select version_id from smoke_alpha_bronze.reference_versions order by 1")
    again = replay(duckdb_destination, tmp_path)
    assert again.totals == first.totals
    assert query(duckdb_destination, tmp_path,
                 "select version_id from smoke_alpha_bronze.reference_versions order by 1") == ids


def test_manifest_only_change_versions_only_the_declaration(cache_dir, root, duckdb_destination,
                                                            tmp_path):
    place(root, "a")
    acquire(root, cache_dir, day=0)
    manifest = (STATES / "a" / "manifest.yaml").read_text(encoding="utf-8")
    place(root, files={"manifest.yaml": manifest.replace(
        "    schema_version: 1\n    key: [code]", "    schema_version: 2\n    key: [code]")})
    acquire(root, cache_dir, day=1)
    replay(duckdb_destination, tmp_path)
    assert changes(duckdb_destination, tmp_path, "codes")[0] == [
        ("X1", "new"), ("X2", "new"), ("X3", "new")]
    assert changes(duckdb_destination, tmp_path, "manifest")[0] == [
        ("codes", "new"), ("pairs", "new"), ("codes", "changed")]


def test_complete_empty_register_marks_rows_absent(cache_dir, root, duckdb_destination,
                                                   tmp_path):
    place(root, "a")
    acquire(root, cache_dir, day=0)
    place(root, files={"pairs.csv": "left,right,weight\n"})
    receipt = acquire(root, cache_dir, day=1)
    assert receipt["status"] == "complete"
    replay(duckdb_destination, tmp_path)
    assert [c for _, c in changes(duckdb_destination, tmp_path, "pairs")[0]] == [
        "new", "new", "absent", "absent"]


def test_missing_file_is_a_failed_check_not_absence(cache_dir, root, duckdb_destination,
                                                    tmp_path):
    folder = place(root, "a")
    acquire(root, cache_dir, day=0)
    (folder / "pairs.csv").rename(folder / "pairs.csv.moved")
    receipt = acquire(root, cache_dir, day=1)
    assert receipt["status"] == "stopped" and "pairs" in receipt["reason"]
    assert receipt["missing"] == [{"key": "register/pairs", "reason": "pairs.csv: file not found"}]
    result = replay(duckdb_destination, tmp_path)
    outcomes = query(duckdb_destination, tmp_path,
                     "select logical_key, outcome from smoke_alpha_bronze.reference_fetches "
                     "where fetched_at > (select min(fetched_at) from "
                     "smoke_alpha_bronze.reference_fetches) order by fetch_id")
    assert outcomes == [("manifest", "ok"), ("register/codes", "ok"),
                        ("register/pairs", "local_error")]
    assert [c for _, c in changes(duckdb_destination, tmp_path, "pairs")[0]] == ["new", "new"]
    assert result.receipt["missing_scope_list"] == []  # pairs keeps its earlier snapshot


def test_refresh_replays_then_fails_on_a_stopped_read(cache_dir, root, duckdb_destination,
                                                      tmp_path, monkeypatch):
    from plumber.sources.acquire import AcquisitionFailed

    monkeypatch.setenv("PLUMBER_REFERENCE_DIR", str(root))
    place(root, files={"manifest.yaml": "manifest_version: 1\ntenant: smoke_alpha\n"
                                        "registers: {}\nsurprise: 1\n"})
    t = tenant()
    result = refresh_source(t, SOURCE, t.sources["reference"], duckdb_destination,
                            str(tmp_path / "dlt"))
    assert result.acquisition["status"] == "stopped"
    assert isinstance(result.error, AcquisitionFailed)
    assert result.ingest.totals["reference_fetches"] == 1
    assert result.ingest.totals["reference_versions"] == 0


def test_declared_incomplete_register_never_implies_absence(cache_dir, root, duckdb_destination,
                                                            tmp_path):
    manifest = (STATES / "a" / "manifest.yaml").read_text(encoding="utf-8").replace(
        "    columns: [left, right, weight]", "    columns: [left, right, weight]\n"
        "    complete: false")
    place(root, "a", files={"manifest.yaml": manifest})
    receipt = acquire(root, cache_dir, day=0)
    assert receipt["status"] == "complete" and receipt["outcomes"] == {"ok": 2, "partial": 1}
    place(root, files={"pairs.csv": "left,right,weight\nP1,P2,0.5\n"})
    acquire(root, cache_dir, day=1)
    result = replay(duckdb_destination, tmp_path)
    assert [c for _, c in changes(duckdb_destination, tmp_path, "pairs")[0]] == ["new", "new"]
    assert "pairs|pairs" in result.receipt["missing_scope_list"]  # never completely observed


def test_register_removed_from_manifest_keeps_its_rows(cache_dir, root, duckdb_destination,
                                                       tmp_path):
    place(root, "a")
    acquire(root, cache_dir, day=0)
    manifest = (STATES / "a" / "manifest.yaml").read_text(encoding="utf-8").split("  pairs:")[0]
    place(root, files={"manifest.yaml": manifest})
    assert acquire(root, cache_dir, day=1)["local_reads"] == 2
    replay(duckdb_destination, tmp_path)
    assert changes(duckdb_destination, tmp_path, "manifest")[0] == [
        ("codes", "new"), ("pairs", "new"), ("pairs", "absent")]
    assert [c for _, c in changes(duckdb_destination, tmp_path, "pairs")[0]] == ["new", "new"]


# --- invalid registers: refused whole, earlier versions stay current ------------------------

HEADER = "code,label,note\n"
# A cell that is not valid UTF-8: a raw 0xE9 byte between two high-entropy ASCII parts (upper
# case letters outside the hex alphabet, so no digest or generated id can reproduce them).
NOT_UTF8_CELL = "QZXJ_NOT_UTF8_CELL_KWYV\xe9VYWK_TAIL_JXZQ"
NOT_UTF8_ASCII_PARTS = ("QZXJ_NOT_UTF8_CELL_KWYV", "VYWK_TAIL_JXZQ")


def echoed_cell_forms() -> list[str]:
    """Every complete form in which a refused cell could reappear in a receipt or ledger: the
    plain sentinel, each ASCII part of the invalid-UTF-8 cell, and that cell decoded as Latin-1
    or CP1252, with a replacement character, and JSON-escaped."""
    raw = NOT_UTF8_CELL.encode("cp1252")
    decoded = {raw.decode("latin-1"), raw.decode("cp1252"), raw.decode("utf-8", errors="replace")}
    return [SENTINEL, *NOT_UTF8_ASCII_PARTS, *decoded, *(json.dumps(d)[1:-1] for d in decoded)]


BAD_REGISTERS = {
    "duplicate key": (HEADER + f"X1,a,\nX1,{SENTINEL},\n").encode(),
    "ragged row": (HEADER + f"X1,a,\nX2,{SENTINEL}\n").encode(),
    "empty key": (HEADER + f"X1,a,\n  ,{SENTINEL},\n").encode(),
    "wrong header": f"code,label,{SENTINEL}\nX1,a,\n".encode(),
    "not utf-8": (HEADER + f"X1,{NOT_UTF8_CELL},\n").encode("cp1252"),
    "nul byte": (HEADER + f"X1,{SENTINEL}\x00,\n").encode(),
    "malformed quotes": (HEADER + f'X1,"{SENTINEL}"x,\n').encode(),
    "zero bytes": b"",
}


@pytest.mark.parametrize("case", sorted(BAD_REGISTERS))
def test_invalid_register_is_refused_whole_without_echo(case, cache_dir, root, duckdb_destination,
                                                        tmp_path):
    place(root, "a")
    acquire(root, cache_dir, day=0)
    place(root, files={"codes.csv": BAD_REGISTERS[case]})
    receipt = acquire(root, cache_dir, day=1)
    assert receipt["status"] == "stopped" and "codes" in receipt["reason"]
    entry = [e for e in ledger(cache_dir) if e["logical_key"] == "register/codes"][-1]
    assert entry["outcome"] == "invalid" and entry["sha256"]  # kept as evidence
    text = json.dumps([receipt, ledger(cache_dir)])
    assert not [form for form in echoed_cell_forms() if form in text]
    result = replay(duckdb_destination, tmp_path)
    assert [c for _, c in changes(duckdb_destination, tmp_path, "codes")[0]] == ["new"] * 3
    assert not result.errors
    assert query(duckdb_destination, tmp_path,
                 "select count(*) from smoke_alpha_bronze.reference_versions "
                 "where is_current and payload_hash is not null and record_type = 'codes'") == [(3,)]


def test_row_and_size_limits_refuse_instead_of_truncating(cache_dir, root):
    place(root, "a")
    receipt = acquire(root, cache_dir, config={"max_rows": 2})
    assert receipt["status"] == "stopped"
    codes = [e for e in ledger(cache_dir) if e["logical_key"] == "register/codes"][-1]
    assert codes["outcome"] == "invalid" and "more than 2 data rows" in codes["reason"]
    receipt = acquire(root, cache_dir, day=1, config={"max_file_bytes": 20})
    sized = [e for e in ledger(cache_dir) if e["logical_key"] == "register/codes"][-1]
    assert sized["outcome"] == "local_error" and "20-byte limit" in sized["reason"]
    assert sized["sha256"] is None  # nothing stored, nothing truncated


@pytest.mark.parametrize("override", [{"max_file_bytes": HARD_MAX_FILE_BYTES + 1},
                                      {"max_rows": HARD_MAX_ROWS + 1}, {"max_rows": 0},
                                      {"registers": ["codes"]}])
def test_config_can_tighten_not_loosen(override):
    with pytest.raises(TenantConfigError):
        tenant(override)


# --- invalid manifests: no register is read -------------------------------------------------

GOOD = (STATES / "a" / "manifest.yaml")
BAD_MANIFESTS = {
    "unknown key": "manifest_version: 1\ntenant: smoke_alpha\nregisters: {}\nextra: 1\n",
    "unknown register key": ("manifest_version: 1\ntenant: smoke_alpha\nregisters:\n  codes:\n"
                             "    file: codes.csv\n    schema_version: 1\n    key: [code]\n"
                             "    columns: [code, label, note]\n    typo: true\n"),
    "duplicate register": ("manifest_version: 1\ntenant: smoke_alpha\nregisters:\n"
                           "  codes: {file: codes.csv, schema_version: 1, key: [code], "
                           "columns: [code, label, note]}\n"
                           "  codes: {file: pairs.csv, schema_version: 1, key: [left], "
                           "columns: [left, right, weight]}\n"),
    "yaml alias": ("manifest_version: 1\ntenant: smoke_alpha\nx: &a [1]\nregisters: *a\n"),
    "string schema version": ("manifest_version: 1\ntenant: smoke_alpha\nregisters:\n  codes:\n"
                              "    {file: codes.csv, schema_version: '1', key: [code], "
                              "columns: [code, label, note]}\n"),
    "key not a column": ("manifest_version: 1\ntenant: smoke_alpha\nregisters:\n  codes:\n"
                         "    {file: codes.csv, schema_version: 1, key: [id], "
                         "columns: [code, label, note]}\n"),
    "reserved name": ("manifest_version: 1\ntenant: smoke_alpha\nregisters:\n  manifest:\n"
                      "    {file: codes.csv, schema_version: 1, key: [code], "
                      "columns: [code, label, note]}\n"),
    "same file twice": ("manifest_version: 1\ntenant: smoke_alpha\nregisters:\n"
                        "  a: {file: codes.csv, schema_version: 1, key: [code], "
                        "columns: [code, label, note]}\n"
                        "  b: {file: codes.csv, schema_version: 1, key: [code], "
                        "columns: [code, label, note]}\n"),
    "parent path": ("manifest_version: 1\ntenant: smoke_alpha\nregisters:\n  codes:\n"
                    "    {file: ../smoke_beta/codes.csv, schema_version: 1, key: [code], "
                    "columns: [code, label, note]}\n"),
    "absolute path": ("manifest_version: 1\ntenant: smoke_alpha\nregisters:\n  codes:\n"
                      "    {file: /etc/passwd.csv, schema_version: 1, key: [code], "
                      "columns: [code, label, note]}\n"),
    "nested path": ("manifest_version: 1\ntenant: smoke_alpha\nregisters:\n  codes:\n"
                    "    {file: sub/codes.csv, schema_version: 1, key: [code], "
                    "columns: [code, label, note]}\n"),
    "wrong version": "manifest_version: 2\ntenant: smoke_alpha\nregisters: {}\n",
    "not a mapping": "- smoke_alpha\n",
    "invalid yaml": f"manifest_version: 1\ntenant: smoke_alpha\nregisters: [{SENTINEL}\n",
    "missing tenant": "manifest_version: 1\nregisters: {}\n",
}


@pytest.mark.parametrize("case", sorted(BAD_MANIFESTS))
def test_invalid_manifest_reads_no_register(case, cache_dir, root):
    place(root, "a", files={"manifest.yaml": BAD_MANIFESTS[case]})
    receipt = acquire(root, cache_dir)
    assert receipt["status"] == "stopped" and receipt["local_reads"] == 1
    [entry] = ledger(cache_dir)
    assert entry["outcome"] == "invalid" and entry["logical_key"] == "manifest"
    assert SENTINEL not in json.dumps([receipt, entry])


def test_manifest_for_another_tenant_is_refused(cache_dir, root):
    place(root, "a")
    shutil.copyfile(STATES / "cross_tenant" / "manifest.yaml", root / TENANT / "manifest.yaml")
    receipt = acquire(root, cache_dir)
    assert receipt["status"] == "stopped" and receipt["local_reads"] == 1
    assert "tenant does not match the run tenant" in ledger(cache_dir)[0]["reason"]
    assert "smoke_beta" not in json.dumps(receipt)


def test_missing_manifest_and_unconfigured_root(cache_dir, root, monkeypatch):
    receipt = acquire(root, cache_dir)  # no tenant folder at all
    assert receipt["status"] == "stopped"
    assert ledger(cache_dir)[0]["outcome"] == "local_error"
    assert "does not exist" in ledger(cache_dir)[0]["reason"]
    monkeypatch.delenv("PLUMBER_REFERENCE_DIR", raising=False)
    t = tenant()
    receipt = acquire_source(SOURCE, t.sources["reference"], t.id,
                             SourceCache(cache_dir, t.id, "reference"),
                             **FakeTime(DAY0 + timedelta(days=1)).kwargs())
    assert receipt["status"] == "stopped" and "not configured" in receipt["reason"]
    assert str(root) not in json.dumps(receipt)


# --- isolation and path confinement ---------------------------------------------------------


def test_other_tenants_folder_is_never_read(cache_dir, root):
    place(root, "a")
    beta = root / "smoke_beta"
    shutil.copytree(OTHER, beta)
    assert acquire(root, cache_dir)["status"] == "complete"
    marker = b"BETA_ONLY_MARKER"
    files = [p for p in cache_dir.rglob("*") if p.is_file()]
    assert files and not any(marker in p.read_bytes() for p in files)
    assert not (cache_dir / "tenants" / "smoke_beta").exists()


@pytest.mark.parametrize("name", ["../smoke_beta/codes.csv", "/etc/passwd", ".hidden.csv",
                                  "sub/codes.csv", "..", "", "codes.csv\x00", "a\\b.csv"])
def test_unsafe_names_are_refused(root, name):
    place(root, "a")
    with pytest.raises(LocalInputError, match="file name refused"):
        TenantFolder(root, TENANT).read(name, 1000)


@pytest.mark.parametrize("name", ["codes.csv\n", "codes.csv\r\n", "codes.csv\r", "codes .csv",
                                  "codes.csv ", " codes.csv", "codes\t.csv", "\ncodes.csv",
                                  "a" * 101, None, b"codes.csv", 7])
def test_names_with_newlines_whitespace_or_wrong_type_are_refused(root, name):
    place(root, "a")
    with pytest.raises(LocalInputError, match="file name refused"):
        TenantFolder(root, TENANT).read(name, 1000)


@pytest.mark.parametrize("name", ["c", "codes.csv", "0a", "a" * 100, "a-b_c.d.csv"])
def test_valid_name_boundaries_are_accepted(name):
    assert check_file_name(name) == name


@pytest.mark.parametrize("tenant_id", ["../x", "pg_catalog", "Smoke", "a", "x/y",
                                       "smoke_alpha\n", "smoke_alpha\r\n", "smoke alpha",
                                       "smoke_alpha ", "\nsmoke_alpha", "smoke\talpha",
                                       "a" + "b" * 31, None, b"smoke_alpha", 1])
def test_unsafe_tenant_ids_are_refused(root, tenant_id):
    with pytest.raises(LocalInputError, match="tenant id refused"):
        TenantFolder(root, tenant_id)


@pytest.mark.parametrize("tenant_id", ["ab", "a" + "b" * 30, "smoke_alpha", "t0_"])
def test_valid_tenant_id_boundaries_are_accepted(root, tenant_id):
    assert TenantFolder(root, tenant_id).tenant_id == tenant_id


def test_symlinks_and_hard_links_are_refused(cache_dir, root, tmp_path):
    shutil.copytree(OTHER, root / "smoke_beta")
    folder = place(root, "a")
    os.symlink(root / "smoke_beta" / "codes.csv", folder / "linked.csv")
    with pytest.raises(LocalInputError, match="symlinks are refused"):
        TenantFolder(root, TENANT).read("linked.csv", 1000)
    os.link(root / "smoke_beta" / "manifest.yaml", folder / "hard.csv")
    with pytest.raises(LocalInputError, match="more than one hard link"):
        TenantFolder(root, TENANT).read("hard.csv", 1000)
    os.mkfifo(folder / "pipe.csv")
    with pytest.raises(LocalInputError, match="not a regular file"):
        TenantFolder(root, TENANT).read("pipe.csv", 1000)
    # A tenant folder that is itself a symlink (to another tenant's folder) is refused.
    other_root = tmp_path / "other_root"
    other_root.mkdir()
    os.symlink(root / "smoke_beta", other_root / TENANT)
    with pytest.raises(LocalInputError, match="not a plain folder"):
        TenantFolder(other_root, TENANT).read("manifest.yaml", 1000)
    # Through the source: a register that is a symlink is a failed read, nothing cached.
    manifest = (STATES / "a" / "manifest.yaml").read_text(encoding="utf-8")
    place(root, files={"manifest.yaml": manifest.replace("file: codes.csv", "file: linked.csv")})
    receipt = acquire(root, cache_dir)
    assert receipt["status"] == "stopped"
    linked = [e for e in ledger(cache_dir) if e["logical_key"] == "register/codes"][-1]
    assert linked["outcome"] == "local_error" and linked["sha256"] is None
    assert not any(b"BETA_ONLY_MARKER" in p.read_bytes()
                   for p in cache_dir.rglob("*") if p.is_file())


def test_replay_parser_refuses_another_tenants_reads():
    body = (STATES / "a" / "manifest.yaml").read_bytes()
    own = ResponseMeta("manifest", {}, {"tenant": TENANT}, "manifest")
    assert manifest_parser(TENANT)(own, body).valid
    assert not manifest_parser("smoke_beta")(own, body).valid  # label is another tenant
    relabelled = ResponseMeta("manifest", {}, {"tenant": "smoke_beta"}, "manifest")
    assert not manifest_parser("smoke_beta")(relabelled, body).valid  # body names alpha
    assert not register_parser("smoke_beta")(
        ResponseMeta("register", {"declaration": "{}"}, {"tenant": TENANT}, "r"), b"").valid


# --- offline replay, zero tenants, disabled source ------------------------------------------


def test_replay_needs_neither_the_input_nor_the_root(cache_dir, root, duckdb_destination,
                                                     tmp_path, monkeypatch):
    place(root, "a")
    acquire(root, cache_dir)
    first = replay(duckdb_destination, tmp_path)
    root.rename(tmp_path / "gone")  # the input is no longer available
    monkeypatch.delenv("PLUMBER_REFERENCE_DIR", raising=False)
    again = replay(duckdb_destination, tmp_path)
    assert again.totals == first.totals and not again.errors
    assert again.loaded["reference_payloads"] == 0


def test_disabled_source_and_zero_tenants_need_no_reference_folder(monkeypatch, cache_dir):
    monkeypatch.delenv("PLUMBER_REFERENCE_DIR", raising=False)
    registry = registry_from_modules(BUILTIN_SOURCE_MODULES)
    off = build_tenant({"id": "quiet_tenant", "name": "Q", "sources": {"reference":
                                                                        {"enabled": False}}},
                       PlatformDefaults(), registry)
    assert refresh_tenant(off, registry=registry) == []
    from conftest import PRODUCTION_TRANSFORM_DIR

    assert list(build_definitions({}, registry, PRODUCTION_TRANSFORM_DIR).assets or []) == []
    assert list(build_definitions({off.id: off}, registry,
                                  PRODUCTION_TRANSFORM_DIR).assets or []) == []
    on = build_tenant({"id": "ref_tenant", "name": "R", "sources": {"reference": {}}},
                      PlatformDefaults(), registry)
    defs = build_definitions({on.id: on}, registry, PRODUCTION_TRANSFORM_DIR)
    keys = defs.resolve_asset_graph().get_all_asset_keys()
    # Its ingest asset plus the Silver models that read only `reference` (ADR 0020): the register
    # models plus the registry field rules and their lineage.
    assert {k.path[0] for k in keys} == {"reference", "silver"}
    assert all((k.path[1].startswith("slv_reference__")
               or k.path[1].startswith("slv_audit__ref__")
               or k.path[1] in ("slv_football__registry_fields", "slv_lineage__registry_contributors",
                               "slv_football__registry_field_sets", "slv_lineage__registry_parents"))
               for k in keys if k.path[0] == "silver")
