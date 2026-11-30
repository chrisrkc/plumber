"""Talk to Cube's REST API as one tenant: read the metric catalogue, run metric queries.

Every request carries a short-lived token whose `tenant` claim is the server's tenant.
Only members of public views are used; private cubes are ignored even if Cube lists them.

What: An async client for Cube's REST API (GET /meta, POST /load) that always acts as the
    server's one tenant, plus the parser that turns /meta into a `Catalogue` of metrics and
    dimensions.
Why: The semantic layer is the only way out of the warehouse (AGENTS.md): the MCP server never
    talks to Postgres and never sends SQL, only Cube queries by member name. Keeping all Cube
    access here keeps the MCP layer thin and swappable (ADR 0010; Cube tenancy in ADR 0009).
Component: the `mcp` container at run time (one CubeClient per server process, created in
    server.main). Also `mcp-test`, where the HTTP transport is replaced by a fake Cube.
Used by: plumber_mcp.server (CubeClient, Catalogue, CubeError, parse_catalogue; the startup
    catalogue fetch also uses CubeClient.token and base_url); serving/tests/test_server.py.
Uses: Cube's REST API at CUBE_API_URL (http://cube:4000/cubejs-api/v1 in compose.yaml):
    /meta (the compiled model for the token's tenant) and /load (run a query). Tokens are
    HS256 JWTs signed with CUBE_API_SECRET, which semantic/cube.js verifies (checkAuth). The
    members come from the public views in semantic/model/views/ (none in Phase 0, so the
    catalogue is empty); `meta.unit` from the cube measures.
"""

import asyncio
import time
from dataclasses import dataclass, field
from typing import Any

import httpx
import jwt


class CubeError(RuntimeError):
    """Cube refused or failed a request."""


@dataclass(frozen=True)
class Member:
    # One measure or dimension of a public view, as listed by Cube's /meta endpoint.
    name: str  # full Cube name, e.g. <view>.<measure>
    short: str  # name without the view, e.g. <measure>
    view: str
    title: str
    description: str
    type: str  # measure: number/count...; dimension: string/number/time/boolean
    unit: str | None = None


@dataclass(frozen=True)
class Catalogue:
    """Metrics (measures) and their dimensions, from Cube's public views."""

    metrics: dict[str, Member] = field(default_factory=dict)  # short name -> measure
    dimensions: dict[str, dict[str, Member]] = field(default_factory=dict)  # view -> short -> dim
    time_dimensions: dict[str, Member] = field(default_factory=dict)  # view -> time dimension

    def metric(self, name: str) -> Member | None:
        # Accepts the short name (<measure>) or the full Cube name (<view>.<measure>). None
        # means "not in the catalogue": the caller refreshes once, then refuses it.
        if name in self.metrics:
            return self.metrics[name]
        return next((m for m in self.metrics.values() if m.name == name), None)


def parse_catalogue(meta: dict[str, Any]) -> Catalogue:
    # Build the catalogue from Cube's /meta response. This is the allow-list the server
    # validates every get_metric argument against, so what it skips matters:
    #   - anything that is not a view (cubes are private; Cube lists them anyway in dev mode,
    #     which serving/tests/test_server.py simulates with a private cube),
    #   - views or members marked not public / not visible.
    # It is also used once at startup (server.fetch_catalogue_at_startup) to write the tool
    # description.
    catalogue = Catalogue()
    for view in meta.get("cubes", []):
        if view.get("type") != "view" or not view.get("public", view.get("isVisible", True)):
            continue
        view_name = view["name"]
        for raw in view.get("measures", []):
            if not raw.get("isVisible", True):
                continue
            member = _member(raw, view_name)
            # Clients name metrics by short name, so it must be unique across views.
            if member.short in catalogue.metrics:
                raise CubeError(f"metric name {member.short!r} is defined in two views")
            catalogue.metrics[member.short] = member
        for raw in view.get("dimensions", []):
            if not raw.get("isVisible", True):
                continue
            member = _member(raw, view_name)
            if member.type == "time":
                # One time dimension per view is the v0 convention.
                catalogue.time_dimensions.setdefault(view_name, member)
            else:
                catalogue.dimensions.setdefault(view_name, {})[member.short] = member
    return catalogue


def _member(raw: dict[str, Any], view: str) -> Member:
    # Cube names members "<view>.<member>"; prefixed join members look like
    # "<view>.<cube>_<member>" (`prefix: true` on a view's join path).
    # The unit comes from the measure's `meta.unit` in the cube YAML.
    name = raw["name"]
    return Member(
        name=name,
        short=name.split(".", 1)[1],
        view=view,
        title=raw.get("shortTitle") or raw.get("title") or name,
        description=(raw.get("description") or "").strip(),
        type=raw.get("type", ""),
        unit=(raw.get("meta") or {}).get("unit"),
    )


class CubeClient:
    # Async Cube REST client bound to one tenant. The tenant is set once, from Settings, and
    # every request carries a fresh token for it; there is no way to pass another tenant
    # per call.
    def __init__(
        self,
        base_url: str,
        secret: str,
        tenant: str,
        token_ttl_seconds: int = 300,
        http: httpx.AsyncClient | None = None,
        catalogue_ttl_seconds: float = 60,
    ) -> None:
        # `http` lets tests inject an httpx.AsyncClient with a MockTransport (fake Cube).
        # The 30 s timeout is per HTTP request; load() has its own overall deadline.
        self.base_url = base_url.rstrip("/")
        self.tenant = tenant
        self._secret = secret
        self._token_ttl = token_ttl_seconds
        self._http = http or httpx.AsyncClient(timeout=30)
        # Cached catalogue, refreshed after catalogue_ttl_seconds (60 s by default) or on
        # demand (server.get_metric refreshes once when a name is missing), so a model change
        # in Cube shows up in validation without restarting the server (the tool description,
        # written at startup, still needs a restart).
        self._catalogue: Catalogue | None = None
        self._catalogue_at = 0.0
        self._catalogue_ttl = catalogue_ttl_seconds

    def token(self) -> str:
        # A new short-lived JWT for every request: payload {"tenant", "iat", "exp"}, HS256,
        # the same shape semantic/tools/token.js produces. Cube's checkAuth rejects it once
        # `exp` passes (token_ttl_seconds, 300 by default).
        now = int(time.time())
        claims = {"tenant": self.tenant, "iat": now, "exp": now + self._token_ttl}
        return jwt.encode(claims, self._secret, algorithm="HS256")

    async def _request(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        # The bare JWT as the Authorization header, as semantic/cube.js checkAuth expects.
        headers = {"Authorization": self.token()}
        try:
            response = await self._http.request(
                method, f"{self.base_url}{path}", headers=headers, **kwargs
            )
        except httpx.HTTPError as exc:
            # Only the exception class is reported, not its text, so connection details aren't
            # echoed to the MCP client (server.py turns CubeError into a ToolError message).
            raise CubeError(f"cannot reach the semantic layer: {exc.__class__.__name__}") from exc
        try:
            body = response.json()
        except ValueError:
            body = {}
        # e.g. 403 from checkAuth (unknown or invalid tenant) or a query error. Cube's
        # `error` text is passed on to the caller.
        if response.status_code >= 400:
            raise CubeError(f"semantic layer error {response.status_code}: {body.get('error', '')}")
        return body

    async def catalogue(self, refresh: bool = False) -> Catalogue:
        # The tenant's public metrics and dimensions, from /meta, cached for
        # catalogue_ttl_seconds. Monotonic clock, so wall-clock changes don't matter.
        stale = time.monotonic() - self._catalogue_at > self._catalogue_ttl
        if self._catalogue is None or stale or refresh:
            self._catalogue = parse_catalogue(await self._request("GET", "/meta"))
            self._catalogue_at = time.monotonic()
        return self._catalogue

    async def load(
        self, query: dict[str, Any], timeout_seconds: float = 60, poll_seconds: float = 0.5
    ) -> list[dict[str, Any]]:
        """Run a query. Cube answers "Continue wait" while it's still working; ask again."""
        # POST with the query as JSON (semantic/tools/query.js uses GET). The query names
        # members only; the tenant comes from the token. Polls every poll_seconds until
        # timeout_seconds have passed.
        deadline = time.monotonic() + timeout_seconds
        while True:
            body = await self._request("POST", "/load", json={"query": query})
            if body.get("error") == "Continue wait":
                if time.monotonic() > deadline:
                    raise CubeError("the semantic layer took too long to answer")
                await asyncio.sleep(poll_seconds)
                continue
            if "error" in body:
                raise CubeError(f"semantic layer error: {body['error']}")
            return list(body.get("data", []))

    async def aclose(self) -> None:
        await self._http.aclose()
