"""Private reference registers: tenant-owned CSV files, versioned in Bronze like provider data.

What: SOURCE, a cached source (plumber.sources.cached) with a `local` acquisition
    (docs/adr/0019-local-reference-acquisition.md):
    - acquire: reads `<REFERENCE_DIR>/<tenant>/manifest.yaml`, then every CSV register it
      declares, from the run tenant's own folder only, through AcquireContext.read_local
      (no network; tenant-confined paths, see plumber.sources.local). Each file's original
      bytes become a cache blob and each read a ledger entry, every run (an unchanged file
      is a new successful check, not a new version).
    - manifest (`manifest_version: 1`, `tenant`, `registers: {<name>: {file, schema_version,
      key, columns, complete}}`): parsed with a YAML loader that refuses aliases and
      duplicate keys; unknown keys are errors; the tenant must be the run tenant (a manifest
      for another tenant is refused and no register is read). Each declaration is a record
      `manifest|manifest|<register>`, so a schema version bump, a changed key or column list
      or a removed register is a version of that record (manifest revision history).
    - register CSV: UTF-8 (BOM allowed), header exactly the declared columns; one record per
      row, `<register>|<register>|<row key>` (the key column's value, or a JSON array of the
      key values for a compound key), payload = {column: cell} with every cell as arrived
      (no trimming or typing). Ragged rows, empty key cells, duplicate row keys, a wrong
      header, NUL bytes, malformed CSV or too many rows make the whole file `invalid`
      (kept as evidence, no records, no absence); messages give counts and line numbers,
      never cell values. A header-only file is a complete, authoritative empty register:
      every earlier row becomes `absent`. A register declared `complete: false` is
      replayed as `partial` evidence and never implies absence.
    - A missing or invalid manifest, or any unreadable or invalid register, ends the session
      `stopped` after reading the rest: the run replays the cache, then fails visibly;
      earlier versions stay current.
    - replay: the standard cached-source replay with the parser bound to the run tenant, so
      a cached manifest or register of another tenant can never be accepted.
Why: Phase 2 needs tenant-owned, private reference data (aliases, mappings, evidence) with the
    same versioned history and offline replay as provider data, without dbt seeds (project-
    wide, baked into images) and without source-specific platform code.
Component: dlt ingestion, in the plumber-pipelines image (dagster-code and pipelines).
Used by: plumber/sources/registry.py (BUILTIN_SOURCE_MODULES); tenant files under
    `sources.reference`; contract docs/contracts/reference.md.
Uses: plumber.sources (contract, cached, acquire, local); pyyaml; pydantic.
"""

from __future__ import annotations

import csv
import io
import json
from collections.abc import Callable
from typing import Annotated, Any, Literal

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    StringConstraints,
    ValidationError,
    model_validator,
)

from plumber.sources.acquire import AcquireContext, AcquisitionStopped, LocalRead
from plumber.sources.cached import (
    TABLES,
    Parsed,
    Record,
    ResponseMeta,
    cover_id,
    replay_source,
)
from plumber.sources.contract import (
    Acquisition,
    AcquisitionPolicy,
    SourceConfig,
    SourceContext,
    SourceSpec,
)

NAME = "reference"
PARSER = "reference.csv/1"
MANIFEST_FILE = "manifest.yaml"
MANIFEST_KEY = "manifest"  # logical key of the manifest read
MANIFEST_RECORD = "manifest"  # record type and scope of the register declarations
MANIFEST_VERSION = 1

# Technical limits. Exceeding one is an error, never a silent truncation.
MAX_MANIFEST_BYTES = 256 * 1024
MAX_REGISTERS = 64
MAX_COLUMNS = 256
MAX_KEY_COLUMNS = 8
MAX_COLUMN_NAME = 128
HARD_MAX_FILE_BYTES = 64 * 1024 * 1024
HARD_MAX_ROWS = 1_000_000
DEFAULT_MAX_FILE_BYTES = 16 * 1024 * 1024
DEFAULT_MAX_ROWS = 200_000
# A single cell may hold at most Python csv's default field size limit (131072 characters);
# a larger cell makes the file invalid. The process-wide limit is not changed.

RegisterName = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_]{0,47}$")]
FileName = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,95}\.csv$")]
ColumnName = Annotated[str, StringConstraints(min_length=1, max_length=MAX_COLUMN_NAME,
                                              pattern=r"^[^\x00-\x1f\x7f]+$")]


class ReferenceConfig(SourceConfig):
    """`sources.reference` in a tenant file. The registers themselves are declared in the
    tenant's private manifest, not here. Limits can be tightened, never loosened."""

    max_file_bytes: int = Field(DEFAULT_MAX_FILE_BYTES, ge=1, le=HARD_MAX_FILE_BYTES)
    max_rows: int = Field(DEFAULT_MAX_ROWS, ge=1, le=HARD_MAX_ROWS)


class RegisterDeclaration(BaseModel):
    """One register in the manifest: its CSV file, schema version, row key and columns."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    file: FileName
    schema_version: StrictInt = Field(ge=1)
    key: list[ColumnName] = Field(min_length=1, max_length=MAX_KEY_COLUMNS)
    columns: list[ColumnName] = Field(min_length=1, max_length=MAX_COLUMNS)
    # false: the file is a partial view (kept as evidence, never implies absence).
    complete: StrictBool = True

    @model_validator(mode="after")
    def _consistent(self) -> RegisterDeclaration:
        if len(set(self.columns)) != len(self.columns):
            raise ValueError("columns must not repeat")
        if len(set(self.key)) != len(self.key):
            raise ValueError("key columns must not repeat")
        if not set(self.key) <= set(self.columns):
            raise ValueError("every key column must be one of the columns")
        return self


class Manifest(BaseModel):
    """`<REFERENCE_DIR>/<tenant>/manifest.yaml`."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    manifest_version: Literal[1]
    tenant: str
    registers: dict[RegisterName, RegisterDeclaration] = Field(default_factory=dict,
                                                               max_length=MAX_REGISTERS)

    @model_validator(mode="after")
    def _consistent(self) -> Manifest:
        if MANIFEST_RECORD in self.registers:
            raise ValueError(f"register name {MANIFEST_RECORD!r} is reserved")
        files = [d.file for d in self.registers.values()]
        if len(set(files)) != len(files):
            raise ValueError("two registers name the same file")
        if MANIFEST_FILE in files:
            raise ValueError("a register cannot be the manifest itself")
        return self


# --- manifest -------------------------------------------------------------------------------


class _ManifestLoader(yaml.SafeLoader):
    """SafeLoader that refuses aliases (no entity expansion) and duplicate mapping keys (a
    repeated register would otherwise silently replace the first)."""

    def compose_node(self, parent: Any, index: Any) -> Any:
        if self.check_event(yaml.AliasEvent):
            event = self.peek_event()
            raise yaml.composer.ComposerError(None, None, "aliases are not allowed",
                                              event.start_mark)
        return super().compose_node(parent, index)

    def construct_mapping(self, node: Any, deep: bool = False) -> Any:
        seen: set[Any] = set()
        for key_node, _ in node.value:
            key = self.construct_object(key_node, deep=True)
            try:
                duplicate = key in seen
            except TypeError:
                duplicate = False
            if duplicate:
                raise yaml.constructor.ConstructorError(None, None, "duplicate key",
                                                        key_node.start_mark)
            if not isinstance(key, (list, dict)):
                seen.add(key)
        return super().construct_mapping(node, deep)


_OWN_YAML_PROBLEMS = ("aliases are not allowed", "duplicate key")


def _describe(exc: ValidationError) -> str:
    """Location and message per error, never the offending value."""
    parts = []
    for err in exc.errors(include_url=False, include_input=False, include_context=False):
        loc = ".".join(str(p) for p in err["loc"]) or "(top level)"
        parts.append(f"{loc}: {err['msg']}")
    return "; ".join(parts)[:1000]


def parse_manifest(body: bytes, tenant_id: str) -> tuple[Manifest | None, list[str]]:
    """The validated manifest for `tenant_id`, or None and the reasons (no values echoed)."""
    if len(body) > MAX_MANIFEST_BYTES:
        return None, [f"{MANIFEST_FILE}: larger than {MAX_MANIFEST_BYTES} bytes"]
    try:
        text = body.decode("utf-8-sig")
    except UnicodeDecodeError:
        return None, [f"{MANIFEST_FILE}: not UTF-8 text"]
    try:
        data = yaml.load(text, Loader=_ManifestLoader)  # noqa: S506 - SafeLoader subclass
    except yaml.MarkedYAMLError as exc:
        mark = exc.problem_mark
        where = f"line {mark.line + 1}, column {mark.column + 1}" if mark else "unknown position"
        why = f" ({exc.problem})" if exc.problem in _OWN_YAML_PROBLEMS else ""
        return None, [f"{MANIFEST_FILE}: invalid YAML at {where}{why}"]
    except yaml.YAMLError:
        return None, [f"{MANIFEST_FILE}: invalid YAML"]
    if not isinstance(data, dict):
        return None, [f"{MANIFEST_FILE}: expected a mapping at the top level"]
    # Checked first: a manifest for another tenant is refused whatever else it holds.
    if data.get("tenant") != tenant_id:
        return None, [f"{MANIFEST_FILE}: tenant does not match the run tenant (refused)"]
    try:
        return Manifest.model_validate(data), []
    except ValidationError as exc:
        return None, [f"{MANIFEST_FILE}: {_describe(exc)}"]


def declaration_json(decl: RegisterDeclaration) -> str:
    """Canonical JSON of a declaration: recorded with each register read, so replay parses
    the file exactly as acquisition did, whatever the manifest says later."""
    return json.dumps(decl.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))


def register_key(name: str) -> str:
    return f"register/{name}"


def row_key(values: list[str]) -> str:
    """One key column: its value. Several: a JSON array of the values (unambiguous)."""
    if len(values) == 1:
        return values[0]
    return json.dumps(values, ensure_ascii=False, separators=(",", ":"))


# --- register CSV ---------------------------------------------------------------------------


def parse_register(name: str, decl: RegisterDeclaration, body: bytes,
                   max_rows: int = HARD_MAX_ROWS) -> Parsed:
    """Validate one register CSV against its declaration and split it into row records."""
    try:
        text = body.decode("utf-8-sig")
    except UnicodeDecodeError:
        return Parsed(valid=False, issues=[f"{decl.file}: not UTF-8 text"])
    if "\x00" in text:
        return Parsed(valid=False, issues=[f"{decl.file}: contains NUL bytes"])
    if not text.strip():
        return Parsed(valid=False, issues=[f"{decl.file}: empty file (no header row)"])
    reader = csv.reader(io.StringIO(text, newline=""), strict=True)
    columns = list(decl.columns)
    key_index = [columns.index(k) for k in decl.key]
    records: list[Record] = []
    seen: set[str] = set()
    ragged: list[int] = []
    empty_key: list[int] = []
    duplicate: list[int] = []
    blank = 0
    header: list[str] | None = None
    try:
        for row in reader:
            if header is None:
                header = row
                if header != columns:
                    first = next((i for i, (a, b) in enumerate(zip(header, columns))
                                  if a != b), min(len(header), len(columns)))
                    return Parsed(valid=False, issues=[
                        f"{decl.file}: header does not match the declared columns "
                        f"({len(columns)} declared, {len(header)} found; first difference at "
                        f"column {first + 1})"])
                continue
            if not row:
                blank += 1
                continue
            if len(records) + len(ragged) + len(empty_key) + len(duplicate) >= max_rows:
                return Parsed(valid=False, issues=[
                    f"{decl.file}: more than {max_rows} data rows (limit; nothing truncated)"])
            line = reader.line_num
            if len(row) != len(columns):
                ragged.append(line)
                continue
            values = [row[i] for i in key_index]
            if any(not v.strip() for v in values):
                empty_key.append(line)
                continue
            key = row_key(values)
            if key in seen:
                duplicate.append(line)
                continue
            seen.add(key)
            records.append(Record(name, name, key, dict(zip(columns, row))))
    except csv.Error:
        return Parsed(valid=False, issues=[
            f"{decl.file}: malformed CSV at line {reader.line_num} (unbalanced quotes, or a "
            f"cell over {csv.field_size_limit()} characters)"])
    issues = [f"{decl.file}: {len(lines)} {what}, first at line {lines[0]}"
              for lines, what in ((ragged, "row(s) with a different column count than the header"),
                                  (empty_key, "row(s) with an empty key cell"),
                                  (duplicate, "row(s) repeating the key of an earlier row"))
              if lines]
    if issues:
        # Nothing is merged or dropped silently: the whole file is refused.
        return Parsed(valid=False, issues=issues)
    envelope = {"register": name, "file": decl.file, "schema_version": decl.schema_version,
                "columns": len(columns), "key": list(decl.key), "rows": len(records),
                "blank_rows": blank, "encoding": "utf-8", "declared_complete": decl.complete}
    if not decl.complete:
        return Parsed(valid=True, records=records, covers=[], envelope=envelope,
                      issues=["declared incomplete in the manifest: no absence inferred"],
                      complete=False)
    # Complete, even with zero rows: an authoritative register snapshot.
    return Parsed(valid=True, records=records, covers=[(name, name)], envelope=envelope)


# --- parsers bound to a tenant --------------------------------------------------------------

ParseFn = Callable[[ResponseMeta, bytes], Parsed]


def _tenant_of(meta: ResponseMeta, tenant_id: str | None) -> str | None:
    """The tenant a read must belong to: the run tenant if given (replay), else the label
    written at acquisition. None (refuse) if they disagree or there is neither."""
    label = meta.labels.get("tenant")
    if tenant_id is None:
        return label
    return tenant_id if label == tenant_id else None


def manifest_parser(tenant_id: str | None = None) -> ParseFn:
    def parse(meta: ResponseMeta, body: bytes) -> Parsed:
        tenant = _tenant_of(meta, tenant_id)
        if tenant is None:
            return Parsed(valid=False, issues=["read does not belong to the run tenant"])
        manifest, issues = parse_manifest(body, tenant)
        if manifest is None:
            return Parsed(valid=False, issues=issues)
        records = [Record(MANIFEST_RECORD, MANIFEST_RECORD, name, decl.model_dump(mode="json"))
                   for name, decl in sorted(manifest.registers.items())]
        return Parsed(valid=True, records=records,
                      covers=[(MANIFEST_RECORD, MANIFEST_RECORD)],
                      envelope={"manifest_version": manifest.manifest_version,
                                "registers": len(records)})
    return parse


def register_parser(tenant_id: str | None = None, max_rows: int = HARD_MAX_ROWS) -> ParseFn:
    def parse(meta: ResponseMeta, body: bytes) -> Parsed:
        if _tenant_of(meta, tenant_id) is None:
            return Parsed(valid=False, issues=["read does not belong to the run tenant"])
        name = meta.labels.get("register", "")
        try:
            decl = RegisterDeclaration.model_validate_json(meta.params.get("declaration", ""))
        except ValidationError:
            return Parsed(valid=False, issues=["register declaration missing or invalid"])
        return parse_register(name, decl, body, max_rows)
    return parse


def reference_parser(tenant_id: str | None = None) -> ParseFn:
    """Dispatch by endpoint: `manifest` or `register`."""
    manifest, register = manifest_parser(tenant_id), register_parser(tenant_id)

    def parse(meta: ResponseMeta, body: bytes) -> Parsed:
        if meta.endpoint == "manifest":
            return manifest(meta, body)
        if meta.endpoint == "register":
            return register(meta, body)
        return Parsed(valid=False, issues=["unknown reference endpoint"])
    return parse


# --- acquisition and replay -----------------------------------------------------------------


def policy(config: ReferenceConfig) -> AcquisitionPolicy:
    # Local reads send no HTTP request, so pacing, retries, quota and the refresh guard have
    # nothing to limit. resume_window_hours=0: an interrupted read is never resumed; the
    # next run simply reads every file again.
    return AcquisitionPolicy(min_interval_seconds=0.0, max_attempts=1, resume_window_hours=0.0)


def acquire(config: ReferenceConfig, ctx: AcquireContext) -> None:
    tenant = ctx.tenant_id
    ctx.scope("expected", MANIFEST_KEY)
    read = ctx.read_local(LocalRead(
        endpoint="manifest", name=MANIFEST_FILE, logical_key=MANIFEST_KEY,
        max_bytes=MAX_MANIFEST_BYTES, labels={"tenant": tenant},
        parse=manifest_parser(tenant)))
    if not read.ok or read.body is None:
        reason = read.entry["reason"] or read.entry["outcome"]
        ctx.scope("missing", MANIFEST_KEY, reason)
        raise AcquisitionStopped(f"reference manifest not usable ({reason}); no register read")
    ctx.scope("fetched", MANIFEST_KEY)
    manifest, _ = parse_manifest(read.body, tenant)
    assert manifest is not None  # the parser just accepted it
    failed: list[str] = []
    for name, decl in sorted(manifest.registers.items()):
        key = register_key(name)
        ctx.scope("expected", key)
        got = ctx.read_local(LocalRead(
            endpoint="register", name=decl.file, logical_key=key,
            max_bytes=config.max_file_bytes,
            params={"declaration": declaration_json(decl)},
            labels={"tenant": tenant, "register": name,
                    "schema_version": str(decl.schema_version),
                    "manifest_sha256": read.entry["sha256"]},
            parse=register_parser(tenant, config.max_rows)))
        if got.entry["outcome"] in ("ok", "partial"):  # partial: declared incomplete
            ctx.scope("fetched", key)
        else:
            ctx.scope("missing", key, got.entry["reason"] or got.entry["outcome"])
            failed.append(name)
    if failed:
        raise AcquisitionStopped(
            f"{len(failed)} reference register(s) unreadable or invalid ({', '.join(failed)}); "
            "their earlier versions stay current")


def expected(config: ReferenceConfig, latest_keys: Any) -> list[str]:
    """The manifest scope plus every register the latest complete manifest declares."""
    names = latest_keys(MANIFEST_KEY) or []
    return [cover_id(MANIFEST_RECORD, MANIFEST_RECORD)] + [cover_id(n, n) for n in sorted(names)]


def build(config: ReferenceConfig, context: SourceContext) -> Any:
    """Replay the tenant's reference cache, with the parser bound to the run tenant."""
    return replay_source(NAME, reference_parser(context.tenant_id), PARSER, expected, config,
                         context)


SOURCE = SourceSpec(
    name=NAME,
    description="Private reference registers: tenant-owned CSV files, read locally.",
    config_model=ReferenceConfig,
    tables=TABLES,
    build=build,
    acquisition=Acquisition(run=acquire, policy=policy, parse=reference_parser(),
                            kind="local"),
)
