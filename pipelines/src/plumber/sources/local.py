"""Private local inputs: read-only, tenant-confined access to `<REFERENCE_DIR>/<tenant>/`.

What: reference_root() resolves the private reference root (PLUMBER_REFERENCE_DIR; compose.yaml
    mounts the host's REFERENCE_DIR there read-only, writer services only). TenantFolder reads
    one file by plain name from the run tenant's own folder, `<root>/<tenant>/<name>`, and
    nothing else:
      - the tenant id is checked against the tenant id rule (plumber.tenants) and the name
        against FILE_NAME_PATTERN (no separators, no leading dot, so no absolute paths,
        parent traversal, hidden files or subfolders);
      - the tenant folder and the file are opened relative to directory descriptors with
        O_NOFOLLOW, so a symlinked tenant folder or file is refused, and the file must be a
        regular file with one hard link (a second link could be another tenant's file);
      - the file must fit `max_bytes`; a larger one is refused, never truncated.
    Every failure is a LocalInputError whose message names the file (a validated name) and
    the reason, never the host path, a cell value or other file contents.
Why: private reference registers are tenant-owned files outside the repo and the images; a
    local acquisition must read only the run tenant's folder and must not become
    a way to read arbitrary host files (docs/adr/0019-local-reference-acquisition.md).
Component: dlt ingestion, in the plumber-pipelines image (dagster-code and pipelines).
Used by: plumber/sources/acquire.py (AcquireContext.read_local).
Uses: env var PLUMBER_REFERENCE_DIR; plumber.tenants.TENANT_ID_PATTERN (imported at call time,
    because plumber.tenants imports plumber.sources).
"""

from __future__ import annotations

import errno
import os
import re
import stat
from pathlib import Path

REFERENCE_DIR_ENV = "PLUMBER_REFERENCE_DIR"
# A plain file name in the tenant's folder: starts with a letter or digit, then letters,
# digits, `_`, `.` or `-`; no `/`, no `\`, so it can't leave the folder or name a hidden file.
FILE_NAME_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,99}$"
_READ_CHUNK = 1 << 20


class LocalInputError(RuntimeError):
    """A local input is missing, refused or unreadable. The message is safe to log."""


def reference_root(path: str | Path | None = None) -> Path:
    """The reference root: `path`, else PLUMBER_REFERENCE_DIR. Raises if neither is set."""
    value = path or os.environ.get(REFERENCE_DIR_ENV)
    if not value:
        raise LocalInputError(f"the reference root is not configured ({REFERENCE_DIR_ENV})")
    return Path(value)


def check_file_name(name: str) -> str:
    # fullmatch, not match: `$` also matches before a final newline, so re.match would accept
    # "codes.csv\n" (same for the tenant id below).
    if not isinstance(name, str) or not re.fullmatch(FILE_NAME_PATTERN, name):
        raise LocalInputError("file name refused: plain names only (letters, digits, _ . -)")
    return name


class TenantFolder:
    """Read-only access to one tenant's folder under the reference root."""

    def __init__(self, root: Path, tenant_id: str) -> None:
        from plumber.tenants import TENANT_ID_PATTERN

        if (not isinstance(tenant_id, str) or not re.fullmatch(TENANT_ID_PATTERN, tenant_id)
                or tenant_id.startswith("pg_")):
            raise LocalInputError("tenant id refused")
        self.root = Path(root)
        self.tenant_id = tenant_id

    def read(self, name: str, max_bytes: int) -> bytes:
        """The bytes of `<root>/<tenant>/<name>`, at most max_bytes (larger is an error)."""
        check_file_name(name)
        try:
            root_fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
        except OSError as exc:
            raise LocalInputError(
                f"reference root unavailable ({exc.__class__.__name__})") from None
        try:
            tenant_fd = self._open_tenant(root_fd)
            try:
                return self._read_file(tenant_fd, name, max_bytes)
            finally:
                os.close(tenant_fd)
        finally:
            os.close(root_fd)

    def _open_tenant(self, root_fd: int) -> int:
        try:
            return os.open(self.tenant_id, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                           dir_fd=root_fd)
        except FileNotFoundError:
            raise LocalInputError("the tenant's reference folder does not exist") from None
        except OSError as exc:
            if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                raise LocalInputError(
                    "the tenant's reference folder is not a plain folder (symlinks are "
                    "refused)") from None
            raise LocalInputError(
                f"the tenant's reference folder is unreadable ({exc.__class__.__name__})"
            ) from None

    @staticmethod
    def _read_file(tenant_fd: int, name: str, max_bytes: int) -> bytes:
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_NOCTTY
        try:
            fd = os.open(name, flags, dir_fd=tenant_fd)
        except FileNotFoundError:
            raise LocalInputError(f"{name}: file not found") from None
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise LocalInputError(f"{name}: symlinks are refused") from None
            raise LocalInputError(f"{name}: unreadable ({exc.__class__.__name__})") from None
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise LocalInputError(f"{name}: not a regular file")
            if st.st_nlink > 1:
                raise LocalInputError(f"{name}: has more than one hard link (refused)")
            if st.st_size > max_bytes:
                raise LocalInputError(f"{name}: larger than the {max_bytes}-byte limit")
            chunks: list[bytes] = []
            size = 0
            while size <= max_bytes:
                chunk = os.read(fd, min(_READ_CHUNK, max_bytes + 1 - size))
                if not chunk:
                    break
                chunks.append(chunk)
                size += len(chunk)
            if size > max_bytes:  # grew while being read
                raise LocalInputError(f"{name}: larger than the {max_bytes}-byte limit")
            return b"".join(chunks)
        except OSError as exc:
            raise LocalInputError(f"{name}: unreadable ({exc.__class__.__name__})") from None
        finally:
            os.close(fd)
