"""Cached sources: replay the private acquisition cache into versioned Bronze tables.

What: cached_source() turns a source's parser and Acquisition into a SourceSpec whose `build`
    replays the cache (never the provider) into five Bronze tables, `<source>_<table>`:
      fetches    every request attempt from the acquisition ledger (failures and retries too)
      snapshots  every cached response body: hash, envelope, validity, issues, coverage
      payloads   distinct record payloads, keyed by the SHA-256 of their canonical JSON (JSONB)
      records    snapshot membership: which record (and payload) each valid snapshot held
      versions   per record, a row whenever its observed state changes: new, changed,
                 absent (missing from a later snapshot of a scope it was in) or reappeared
    Records are identified by (record_type, scope_key, record_key), which is also the
    membership key in `records` (with snapshot_id); a snapshot "covers" the scopes it lists
    completely, which is what makes absence meaningful. A valid but incomplete response
    (outcome `partial`: a missing page, an empty list, unreturned ids) is replayed as
    evidence, its records count as observed, but it never implies absence and never serves
    as the reference list for expected scopes. Versions are derived in fetch order, so
    A -> B -> A gives three versions, and an unchanged fetch or a repeated replay adds none.
    Version ids are hashes of (record, sequence): stable across replays.
Why: Bronze keeps provider data as observed, with correction history, rebuildable from the
    cache alone (docs/adr/0017-bronze-record-versions.md, docs/adr/0016-...).
Component: dlt ingestion, in the plumber-pipelines image.
Used by: source modules (plumber/sources/football_data.py, api_football.py),
    plumber/sources/acquire.py (Parsed, ResponseMeta, cover_id), plumber/ingest.py.
Uses: dlt, plumber.sources.cache, plumber.sources.contract.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import dlt
from dlt.common.schema.typing import TTableSchemaColumns

from plumber.sources.cache import CacheIntegrityError, SourceCache, cache_root, parse_iso
from plumber.sources.contract import (
    Acquisition,
    SourceConfig,
    SourceContext,
    SourceSpec,
    TableSpec,
)

# Ledger outcomes of a stored body: ok (valid and complete), partial (valid, incomplete) and
# invalid (kept as evidence, no records). VALID_OUTCOMES carry records.
BODY_OUTCOMES = ("ok", "partial", "invalid")
VALID_OUTCOMES = ("ok", "partial")
# Cap on lists written into receipts (full counts are always given).
RECEIPT_LIST_CAP = 200


@dataclass(frozen=True)
class ResponseMeta:
    """What a parser knows about the request behind a body."""

    endpoint: str
    params: dict[str, str]
    labels: dict[str, str]
    logical_key: str

    @classmethod
    def from_entry(cls, entry: dict[str, Any]) -> ResponseMeta:
        return cls(entry["endpoint"], entry.get("params") or {}, entry.get("labels") or {},
                   entry["logical_key"])


@dataclass(frozen=True)
class Record:
    """One record in a response: its type, the scope it belongs to, its key and payload."""

    record_type: str
    scope_key: str
    record_key: str
    payload: Any = field(repr=False)


@dataclass
class Parsed:
    """A parser's verdict on one body. covers lists (record_type, scope_key) pairs the body
    holds completely; complete=False means a valid body that is not the whole answer to its
    request (a page of several, an empty list, ids missing), so it is not reused as if it
    were; stop asks acquisition to stop (e.g. the provider says quota is used)."""

    valid: bool
    records: list[Record] = field(default_factory=list)
    covers: list[tuple[str, str]] = field(default_factory=list)
    envelope: dict[str, Any] = field(default_factory=dict)
    issues: list[str] = field(default_factory=list)
    stop: str | None = None
    complete: bool = True


ParseFn = Callable[[ResponseMeta, bytes], Parsed]
# expected(config, latest_keys) -> cover ids the cache should hold; latest_keys(logical_key)
# gives the record keys of the latest valid snapshot for a logical key (None if there is none).
ExpectedFn = Callable[[Any, Callable[[str], list[str] | None]], list[str]]


def cover_id(record_type: str, scope_key: str) -> str:
    return f"{record_type}|{scope_key}"


def payload_hash(payload: Any) -> str:
    """SHA-256 of canonical JSON (sorted keys, no whitespace), independent of key order."""
    text = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(text.encode()).hexdigest()


# --- Bronze tables --------------------------------------------------------------------------

TABLES = (
    TableSpec("fetches", ("fetch_id",), "Every provider request attempt (acquisition ledger)"),
    TableSpec("snapshots", ("snapshot_id",), "Every cached response body, parsed"),
    TableSpec("payloads", ("payload_hash",), "Distinct record payloads (JSONB)"),
    TableSpec("records", ("snapshot_id", "record_type", "scope_key", "record_key"),
              "Snapshot membership: record and payload per snapshot"),
    TableSpec("versions", ("version_id",), "Record version history"),
)

_T, _J, _B, _TS, _BOOL = "text", "json", "bigint", "timestamp", "bool"


def _cols(spec: dict[str, str], required: tuple[str, ...]) -> TTableSchemaColumns:
    return {n: {"data_type": t, "nullable": n not in required} for n, t in spec.items()}  # type: ignore[misc]


COLUMNS: dict[str, TTableSchemaColumns] = {
    "fetches": _cols({
        "fetch_id": _T, "session_id": _T, "seq": _B, "fetched_at": _TS, "endpoint": _T,
        "url": _T, "params": _J, "logical_key": _T, "labels": _J, "attempt": _B,
        "http_status": _B, "outcome": _T, "reason": _T, "sha256": _T, "bytes": _B,
        "content_type": _T, "quota": _J, "covers": _J, "issues": _J, "duration_ms": _B,
        "summary": _J,
    }, ("fetch_id", "session_id", "fetched_at", "outcome")),
    "snapshots": _cols({
        "snapshot_id": _T, "fetched_at": _TS, "endpoint": _T, "logical_key": _T,
        "params": _J, "labels": _J, "sha256": _T, "bytes": _B, "parser": _T, "valid": _BOOL,
        "record_count": _B, "covers": _J, "envelope": _J, "issues": _J,
    }, ("snapshot_id", "fetched_at", "sha256", "valid")),
    "payloads": _cols({"payload_hash": _T, "record_type": _T, "payload": _J},
                      ("payload_hash", "record_type")),
    "records": _cols({
        "snapshot_id": _T, "record_type": _T, "scope_key": _T, "record_key": _T,
        "payload_hash": _T, "fetched_at": _TS, "labels": _J, "ordinal": _B,
        "key_collision": _BOOL,
    }, ("snapshot_id", "record_type", "scope_key", "record_key", "payload_hash")),
    "versions": _cols({
        "version_id": _T, "record_type": _T, "scope_key": _T, "record_key": _T,
        "version_seq": _B, "change": _T, "payload_hash": _T, "snapshot_id": _T,
        "observed_at": _TS, "valid_to_snapshot_id": _T, "valid_to": _TS, "is_current": _BOOL,
    }, ("version_id", "record_type", "scope_key", "record_key", "version_seq", "change")),
}


# --- replay index ---------------------------------------------------------------------------


@dataclass
class _Snap:
    snapshot_id: str
    fetched_at: datetime
    entry: dict[str, Any]
    covers: set[str]
    members: dict[str, dict[str, str]]  # cover id -> record key -> payload hash


class ReplayIndex:
    """One pass over the ledger and blobs: rows for every table except payloads (which are
    streamed separately so payload bodies are never all held in memory)."""

    def __init__(self, source: str, cache: SourceCache, parse: ParseFn, parser: str) -> None:
        self.source, self.cache, self.parse, self.parser = source, cache, parse, parser
        entries, self.torn = cache.read_ledger()
        self.errors: list[str] = []
        if self.torn:
            self.errors.append(f"{self.torn} unreadable ledger line(s) skipped")
        self.fetches = [self._fetch_row(e) for e in entries]
        self.snapshots: list[dict[str, Any]] = []
        self.records: list[dict[str, Any]] = []
        self.payload_snapshots: dict[str, str] = {}  # payload hash -> first sha256 holding it
        self.blob_meta: dict[str, ResponseMeta] = {}  # sha256 -> request meta, to re-parse
        self.latest_keys: dict[str, list[str]] = {}  # logical key -> record keys
        self.collisions = 0
        snaps: list[_Snap] = []
        for e in entries:
            if e["outcome"] in BODY_OUTCOMES and e.get("sha256"):
                snap = self._snapshot(e)
                if snap:
                    snaps.append(snap)
        self.versions = derive_versions(self.source, snaps)

    @staticmethod
    def _fetch_row(e: dict[str, Any]) -> dict[str, Any]:
        row = {k: e.get(k) for k in COLUMNS["fetches"]}
        row["fetched_at"] = parse_iso(e["fetched_at"])
        return row

    def _snapshot(self, e: dict[str, Any]) -> _Snap | None:
        meta = ResponseMeta.from_entry(e)
        row = {"snapshot_id": e["fetch_id"], "fetched_at": parse_iso(e["fetched_at"]),
               "endpoint": e["endpoint"], "logical_key": e["logical_key"],
               "params": e.get("params") or {}, "labels": e.get("labels") or {},
               "sha256": e["sha256"], "bytes": e.get("bytes"), "parser": self.parser,
               "valid": False, "record_count": 0, "covers": [], "envelope": {}, "issues": []}
        self.snapshots.append(row)
        try:
            body = self.cache.read_blob(e["sha256"])
        except CacheIntegrityError as exc:
            row["issues"] = [str(exc)]
            self.errors.append(f"{e['fetch_id']}: {exc}")
            return None
        try:
            parsed = self.parse(meta, body)
        except Exception as exc:  # noqa: BLE001 - recorded as an invalid snapshot
            parsed = Parsed(valid=False, issues=[f"parse error: {exc.__class__.__name__}"])
        valid = parsed.valid and e["outcome"] in VALID_OUTCOMES
        issues = list(parsed.issues)
        if parsed.valid and e["outcome"] not in VALID_OUTCOMES:
            issues.append("parser now accepts a response acquisition rejected")
        if e["outcome"] in VALID_OUTCOMES and not parsed.valid:
            issues.append("parser now rejects a response acquisition accepted")
            self.errors.append(f"{e['fetch_id']}: parser now rejects this cached response")
        covers = {cover_id(t, s) for t, s in parsed.covers}
        row.update(valid=valid, envelope=parsed.envelope, issues=issues,
                   covers=sorted(covers) if valid else [],
                   record_count=len(parsed.records) if valid else 0)
        if not valid:
            return None
        self.blob_meta.setdefault(e["sha256"], meta)
        counts: dict[tuple[str, str, str], int] = {}
        for rec in parsed.records:
            ident = (rec.record_type, rec.scope_key, rec.record_key)
            counts[ident] = counts.get(ident, 0) + 1
        members: dict[str, dict[str, str]] = {}
        seen: dict[tuple[str, str, str], int] = {}
        for ordinal, rec in enumerate(parsed.records):
            ident = (rec.record_type, rec.scope_key, rec.record_key)
            seen[ident] = seen.get(ident, 0) + 1
            # A duplicate identity in one snapshot is kept, suffixed and flagged, never merged.
            key = rec.record_key if seen[ident] == 1 else f"{rec.record_key}#{seen[ident]}"
            digest = payload_hash(rec.payload)
            self.payload_snapshots.setdefault(digest, e["sha256"])
            members.setdefault(cover_id(rec.record_type, rec.scope_key), {})[key] = digest
            self.records.append({
                "snapshot_id": e["fetch_id"], "record_type": rec.record_type,
                "scope_key": rec.scope_key, "record_key": key, "payload_hash": digest,
                "fetched_at": row["fetched_at"], "labels": row["labels"], "ordinal": ordinal,
                "key_collision": counts[ident] > 1,
            })
        for ident, n in counts.items():
            if n > 1:
                self.collisions += n
                issues.append(f"key collision: {ident[0]} {ident[2]!r} x{n}")
        if parsed.complete:  # only a complete response is a reference list
            self.latest_keys[e["logical_key"]] = [r.record_key for r in parsed.records]
        return _Snap(e["fetch_id"], row["fetched_at"], e, covers, members)

    def payload_rows(self, loaded: set[str]) -> Iterator[dict[str, Any]]:
        """Payload rows not yet in Bronze, re-read from their blobs."""
        wanted: dict[str, set[str]] = {}
        for digest, blob in self.payload_snapshots.items():
            if digest not in loaded:
                wanted.setdefault(blob, set()).add(digest)
        emitted: set[str] = set()
        for blob, digests in wanted.items():
            parsed = self.parse(self.blob_meta[blob], self.cache.read_blob(blob))
            for rec in parsed.records:
                digest = payload_hash(rec.payload)
                if digest in digests and digest not in emitted:
                    emitted.add(digest)
                    yield {"payload_hash": digest, "record_type": rec.record_type,
                           "payload": rec.payload}


def derive_versions(source: str, snaps: list[_Snap]) -> list[dict[str, Any]]:
    """Version rows from valid snapshots in fetch order (see the module docstring)."""
    snaps = sorted(snaps, key=lambda s: (s.fetched_at, s.snapshot_id))
    state: dict[tuple[str, str], dict[str, Any]] = {}  # (cover, key) -> latest version row
    # cover -> keys currently present: set by a complete snapshot, extended by partial ones,
    # so a record first seen in a partial view can still become absent later.
    present: dict[str, set[str]] = {}
    rows: list[dict[str, Any]] = []

    def emit(cid: str, key: str, change: str, digest: str | None, snap: _Snap) -> None:
        record_type, scope_key = cid.split("|", 1)
        prev = state.get((cid, key))
        seq = prev["version_seq"] + 1 if prev else 1
        if prev:
            prev.update(valid_to_snapshot_id=snap.snapshot_id, valid_to=snap.fetched_at,
                        is_current=False)
        vid = hashlib.sha256(f"{source}|{cid}|{key}|{seq}".encode()).hexdigest()[:32]
        row = {"version_id": vid, "record_type": record_type, "scope_key": scope_key,
               "record_key": key, "version_seq": seq, "change": change, "payload_hash": digest,
               "snapshot_id": snap.snapshot_id, "observed_at": snap.fetched_at,
               "valid_to_snapshot_id": None, "valid_to": None, "is_current": True}
        state[(cid, key)] = row
        rows.append(row)

    for snap in snaps:
        for cid in sorted(snap.covers | snap.members.keys()):
            current = snap.members.get(cid, {})
            for key, digest in sorted(current.items()):
                prev = state.get((cid, key))
                if prev is None:
                    emit(cid, key, "new", digest, snap)
                elif prev["payload_hash"] is None:
                    emit(cid, key, "reappeared", digest, snap)
                elif prev["payload_hash"] != digest:
                    emit(cid, key, "changed", digest, snap)
            if cid not in snap.covers:
                # A partial view of this scope: absence means nothing, presence does.
                present.setdefault(cid, set()).update(current)
                continue
            for key in sorted(present.get(cid, set()) - current.keys()):
                if state[(cid, key)]["payload_hash"] is not None:
                    emit(cid, key, "absent", None, snap)
            present[cid] = set(current)
    return rows


# --- the source -----------------------------------------------------------------------------


def replay_source(
    name: str, parse: ParseFn, parser: str, expected: ExpectedFn | None, config: Any,
    context: SourceContext,
) -> Any:
    """The dlt source that replays one tenant's cache for `name`. No network access."""
    cache = SourceCache(cache_root(context.cache_root), context.tenant_id, name)
    index = ReplayIndex(name, cache, parse, parser)
    loaded = (context.loaded_keys(f"{name}_payloads", "payload_hash")
              if context.loaded_keys else set())

    def payloads() -> Iterator[dict[str, Any]]:
        yield from index.payload_rows(loaded)

    @dlt.source(name=name, max_table_nesting=0)
    def _source() -> Any:
        for table, rows in (("fetches", index.fetches), ("snapshots", index.snapshots),
                            ("payloads", payloads), ("records", index.records),
                            ("versions", index.versions)):
            spec = next(t for t in TABLES if t.name == table)
            yield dlt.resource(rows, name=f"{name}_{table}", primary_key=list(spec.primary_key),
                               write_disposition="merge", columns=COLUMNS[table])

    expected_covers = expected(config, index.latest_keys.get) if expected else []
    covered = {c for s in index.snapshots if s["valid"] for c in s["covers"]}
    missing = [c for c in expected_covers if c not in covered]
    changes: dict[str, int] = {}
    for v in index.versions:
        changes[v["change"]] = changes.get(v["change"], 0) + 1
    current = {}
    for v in index.versions:
        if v["is_current"] and v["payload_hash"] is not None:
            current[v["record_type"]] = current.get(v["record_type"], 0) + 1
    outcomes: dict[str, int] = {}
    for f in index.fetches:
        outcomes[f["outcome"]] = outcomes.get(f["outcome"], 0) + 1
    context.receipt.update({
        "kind": "replay", "tenant": context.tenant_id, "source": name, "parser": parser,
        "ledger_entries": len(index.fetches), "fetch_outcomes": outcomes,
        "sessions": len({f["session_id"] for f in index.fetches}),
        "snapshots": len(index.snapshots),
        "snapshots_valid": sum(1 for s in index.snapshots if s["valid"]),
        "records": len(index.records), "payloads_distinct": len(index.payload_snapshots),
        "payloads_already_loaded": len(loaded & index.payload_snapshots.keys()),
        "versions": len(index.versions), "version_changes": changes,
        "current_records": current, "key_collisions": index.collisions,
        "expected_scopes": len(expected_covers), "loaded_scopes": len(expected_covers) - len(missing),
        "missing_scopes": len(missing), "missing_scope_list": missing[:RECEIPT_LIST_CAP],
        "errors": index.errors,
    })
    return _source()


def cached_source(
    name: str,
    description: str,
    config_model: type[SourceConfig],
    acquisition: Acquisition,
    parser: str,
    expected: ExpectedFn | None = None,
) -> SourceSpec:
    """A SourceSpec with the standard cached-source tables, replaying the cache in `build`.
    `parser` names the parser version, recorded on every snapshot."""

    def build(config: Any, context: SourceContext) -> Any:
        return replay_source(name, acquisition.parse, parser, expected, config, context)

    return SourceSpec(name=name, description=description, config_model=config_model,
                      tables=TABLES, build=build, acquisition=acquisition)
