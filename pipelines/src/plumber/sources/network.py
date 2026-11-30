"""Offline guard: replay must not open a network connection from Python.

What: offline() blocks every Python-level socket connect and DNS lookup on the current thread
    while it is active (a sys.audit hook) and counts attempts; OfflineError is raised instead.
    The warehouse connection is unaffected: psycopg2 and DuckDB connect from C, not Python.
Why: a rebuild from the cache must make zero provider requests and must not need provider
    secrets (docs/adr/0016-source-acquisition-cache-and-replay.md); the guard turns a bug
    that would quietly call a provider during replay into a failed run.
Component: dlt ingestion, in the plumber-pipelines image.
Used by: plumber/ingest.py (around every source build and load).
Uses: sys.addaudithook (installed once per process; audit hooks can't be removed, so it is
    a no-op unless the thread-local flag is set).
"""

from __future__ import annotations

import sys
import threading
from collections.abc import Iterator
from contextlib import contextmanager

_state = threading.local()
_installed = False
_BLOCKED_EVENTS = frozenset({"socket.connect", "socket.getaddrinfo", "socket.gethostbyname"})


class OfflineError(RuntimeError):
    """Something tried to reach the network while offline() was active."""


def _hook(event: str, args: tuple) -> None:
    if event in _BLOCKED_EVENTS and getattr(_state, "depth", 0) > 0:
        _state.attempts = getattr(_state, "attempts", 0) + 1
        raise OfflineError(f"network access blocked during cache replay ({event})")


def attempts() -> int:
    """Blocked attempts on this thread since the process started."""
    return getattr(_state, "attempts", 0)


@contextmanager
def offline() -> Iterator[None]:
    global _installed
    if not _installed:
        sys.addaudithook(_hook)
        _installed = True
    _state.depth = getattr(_state, "depth", 0) + 1
    try:
        yield
    finally:
        _state.depth -= 1
