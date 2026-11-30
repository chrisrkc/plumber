"""The private acquisition cache: original provider bytes, the fetch ledger and sessions.

What: SourceCache, one tenant's cache for one source under PLUMBER_CACHE_DIR:
    tenants/<tenant>/<source>/blobs/sha256/<ab>/<hash>   original response bytes, immutable,
                                                         content-addressed
    tenants/<tenant>/<source>/ledger/<session>.jsonl     one line per fetch attempt (append only)
    tenants/<tenant>/<source>/receipts/<stamp>-<kind>.json  run receipts (acquire, replay)
    providers/<source>/sessions/<session>.json           acquisition sessions, provider-wide
    providers/<source>/acquire.lock                      one acquisition per provider at a time
    Writes are atomic (temp file + rename) or fsynced appends; nothing here deletes data.
    The provider lock is a kernel `flock` on acquire.lock, held through an open file: the
    kernel releases it when the holder exits or is killed, so there is no stale-lock
    takeover and the file is never removed. Locking that fails or isn't exclusive fails
    closed (CacheError), never silently unlocked.
Why: acquisition and replay are separate steps; a rebuild replays this cache with zero provider
    requests (docs/adr/0016-source-acquisition-cache-and-replay.md). The cache lives outside
    the public repo and is mounted only into writer services.
Component: dlt ingestion, in the plumber-pipelines image (dagster-code and pipelines).
Used by: plumber/sources/acquire.py (writes), plumber/sources/cached.py (replays).
Uses: env var PLUMBER_CACHE_DIR (compose.yaml mounts CACHE_DIR there).
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import secrets
import socket
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

CACHE_DIR_ENV = "PLUMBER_CACHE_DIR"


class CacheError(RuntimeError):
    """The cache is missing, unreadable or inconsistent."""


class CacheIntegrityError(CacheError):
    """A cached blob does not match its SHA-256."""


class CacheBusyError(CacheError):
    """Another acquisition holds the provider lock."""


def cache_root(path: str | Path | None = None) -> Path:
    """The cache root: `path`, else PLUMBER_CACHE_DIR. Raises if neither is set."""
    value = path or os.environ.get(CACHE_DIR_ENV)
    if not value:
        raise CacheError(f"{CACHE_DIR_ENV} is not set; sources with acquisition need a cache")
    return Path(value)


def utc_now() -> datetime:
    return datetime.now(UTC)


def iso(ts: datetime) -> str:
    return ts.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_iso(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def unique_suffix() -> str:
    """12 random hex characters: ids made from a timestamp stay unique within one second."""
    return secrets.token_hex(6)


def write_atomic(path: Path, data: bytes) -> None:
    """Write via a temp file in the same folder, fsync, then rename over `path`."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{unique_suffix()}.tmp")
    with open(tmp, "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def write_json_atomic(path: Path, obj: Any) -> None:
    write_atomic(path, json.dumps(obj, indent=2, sort_keys=True, default=str).encode())


class SourceCache:
    """One tenant's cache for one source, plus the provider-wide session and lock folder."""

    def __init__(self, root: Path, tenant_id: str, source: str) -> None:
        self.root = Path(root)
        self.tenant_id = tenant_id
        self.source = source
        self.dir = self.root / "tenants" / tenant_id / source
        self.provider_dir = self.root / "providers" / source

    # --- blobs ------------------------------------------------------------------------------

    def blob_path(self, digest: str) -> Path:
        return self.dir / "blobs" / "sha256" / digest[:2] / digest

    def put_blob(self, data: bytes) -> str:
        """Store bytes under their SHA-256 and return it. An existing intact blob is kept."""
        digest = sha256(data)
        path = self.blob_path(digest)
        if path.exists() and sha256(path.read_bytes()) == digest:
            return digest
        write_atomic(path, data)  # new, or repairs a corrupt copy with the verified bytes
        return digest

    def read_blob(self, digest: str) -> bytes:
        """The bytes of a blob, verified against its hash."""
        path = self.blob_path(digest)
        try:
            data = path.read_bytes()
        except OSError as exc:
            raise CacheIntegrityError(f"blob {digest[:12]} unreadable ({exc.__class__.__name__})")
        if sha256(data) != digest:
            raise CacheIntegrityError(f"blob {digest[:12]} does not match its SHA-256")
        return data

    # --- ledger -----------------------------------------------------------------------------

    def ledger_path(self, session_id: str) -> Path:
        return self.dir / "ledger" / f"{session_id}.jsonl"

    def append_ledger(self, session_id: str, entry: dict[str, Any]) -> None:
        """Append one fetch observation; flushed and fsynced so a crash loses at most it.
        If a crash left the file without a final newline (a torn last line), a newline is
        appended first: the fragment stays as it was, on its own line, and is reported by
        read_ledger; the new observation is not glued onto it."""
        path = self.ledger_path(session_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps(entry, sort_keys=True, default=str) + "\n"
        with open(path, "ab") as fh:
            if fh.tell() > 0:
                with open(path, "rb") as check:
                    check.seek(-1, os.SEEK_END)
                    if check.read(1) != b"\n":
                        line = "\n" + line
            fh.write(line.encode("utf-8"))
            fh.flush()
            os.fsync(fh.fileno())

    @staticmethod
    def _ledger_lines(path: Path) -> tuple[list[dict[str, Any]], int]:
        entries: list[dict[str, Any]] = []
        torn = 0
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            if not line.strip():
                continue
            try:
                entries.append(json.loads(line))
            except json.JSONDecodeError:
                torn += 1
        return entries, torn

    def read_ledger(self) -> tuple[list[dict[str, Any]], int]:
        """Every fetch observation in time order, and the number of unreadable lines (a line
        torn by a crash is skipped and counted, never repaired in place)."""
        entries: list[dict[str, Any]] = []
        torn = 0
        folder = self.dir / "ledger"
        for path in sorted(folder.glob("*.jsonl")) if folder.is_dir() else []:
            found, bad = self._ledger_lines(path)
            entries += found
            torn += bad
        entries.sort(key=lambda e: (e["fetched_at"], e["fetch_id"]))
        return entries, torn

    def session_attempts(self, session_id: str) -> int:
        """Request attempts recorded for one session (unreadable lines count too: each was
        an attempt). The per-session request cap counts these across resumed runs."""
        path = self.ledger_path(session_id)
        if not path.is_file():
            return 0
        found, torn = self._ledger_lines(path)
        return sum(1 for e in found if e.get("session_id") == session_id) + torn

    # --- sessions and receipts --------------------------------------------------------------

    def session_path(self, session_id: str) -> Path:
        return self.provider_dir / "sessions" / f"{session_id}.json"

    def sessions(self) -> list[dict[str, Any]]:
        """Every acquisition session of this provider (all tenants), oldest first."""
        folder = self.provider_dir / "sessions"
        found = []
        for path in sorted(folder.glob("*.json")) if folder.is_dir() else []:
            try:
                found.append(json.loads(path.read_text(encoding="utf-8")))
            except (OSError, json.JSONDecodeError) as exc:
                raise CacheError(f"session file {path.name} unreadable") from exc
        # Actual start time orders sessions (the refresh guard measures real spacing).
        return sorted(found, key=lambda s: (s["started_at"], s["session_id"]))

    def save_session(self, session: dict[str, Any]) -> None:
        write_json_atomic(self.session_path(session["session_id"]), session)

    def write_receipt(self, kind: str, receipt: dict[str, Any]) -> Path:
        stamp = utc_now().strftime("%Y%m%dT%H%M%S%fZ")
        path = self.dir / "receipts" / f"{stamp}-{unique_suffix()}-{kind}.json"
        write_json_atomic(path, receipt)
        return path

    # --- lock -------------------------------------------------------------------------------

    @contextmanager
    def lock(self) -> Iterator[CacheLock]:
        """Hold the provider lock for the duration; CacheBusyError if another process has it."""
        held = CacheLock(self.provider_dir / "acquire.lock", self.tenant_id)
        held.acquire()
        try:
            yield held
        finally:
            held.release()


class CacheLock:
    """An exclusive, non-blocking `flock` on a lock file that is never deleted.

    The lock belongs to the open file, so the kernel drops it when the holder closes it,
    exits or is killed: an abandoned run never blocks the next one and no process ever
    removes or overwrites a lock another may hold. Verified across separate containers on
    a Docker Desktop bind mount and on Linux volumes. If flock fails (e.g. ENOLCK on a
    filesystem without locking) or a second open of the same file can also take the lock
    (locking is a no-op there), acquisition is refused: fail closed.
    """

    def __init__(self, path: Path, tenant_id: str) -> None:
        self.path = path
        self.tenant_id = tenant_id
        self._fd: int | None = None

    def _info(self) -> bytes:
        return json.dumps({"pid": os.getpid(), "host": socket.gethostname(),
                           "tenant": self.tenant_id, "since": iso(utc_now())}).encode()

    def acquire(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(fd)
            raise CacheBusyError(
                f"another acquisition of {self.path.parent.name} is running; "
                "try again when it has finished") from None
        except OSError as exc:
            os.close(fd)
            raise CacheError(
                f"cannot lock {self.path.name} ({exc.__class__.__name__}, errno {exc.errno}); "
                "acquisition refused because this cache filesystem has no working locks"
            ) from None
        try:
            self._probe()
        except BaseException:
            os.close(fd)
            raise
        self._fd = fd
        # Who holds it, for a person looking at the file; never read back to decide anything.
        os.ftruncate(fd, 0)
        os.pwrite(fd, self._info(), 0)

    def _probe(self) -> None:
        """A second open file description must be refused while we hold the lock."""
        fd = os.open(self.path, os.O_RDWR)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        except OSError as exc:
            raise CacheError(f"cannot verify the lock on {self.path.name} "
                             f"({exc.__class__.__name__})") from None
        finally:
            os.close(fd)
        raise CacheError(f"locks on {self.path.name} are not exclusive on this filesystem; "
                         "acquisition refused")

    @property
    def held(self) -> bool:
        return self._fd is not None

    def release(self) -> None:
        """Unlock and close our own descriptor; the file stays. Safe to call twice."""
        fd, self._fd = self._fd, None
        if fd is None:
            return
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)
