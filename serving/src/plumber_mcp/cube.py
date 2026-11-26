"""Talk to Cube's REST API as one tenant: read the metric catalogue, run metric queries.

Every request carries a short-lived token whose `tenant` claim is the server's tenant.
Only members of public views are used; private cubes are ignored even if Cube lists them.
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
    name: str  # full Cube name, e.g. finance.invoiced_revenue
    short: str  # name without the view, e.g. invoiced_revenue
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
        if name in self.metrics:
            return self.metrics[name]
        return next((m for m in self.metrics.values() if m.name == name), None)


def parse_catalogue(meta: dict[str, Any]) -> Catalogue:
    catalogue = Catalogue()
    for view in meta.get("cubes", []):
        if view.get("type") != "view" or not view.get("public", view.get("isVisible", True)):
            continue
        view_name = view["name"]
        for raw in view.get("measures", []):
            if not raw.get("isVisible", True):
                continue
            member = _member(raw, view_name)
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
    def __init__(
        self,
        base_url: str,
        secret: str,
        tenant: str,
        token_ttl_seconds: int = 300,
        http: httpx.AsyncClient | None = None,
        catalogue_ttl_seconds: float = 60,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.tenant = tenant
        self._secret = secret
        self._token_ttl = token_ttl_seconds
        self._http = http or httpx.AsyncClient(timeout=30)
        self._catalogue: Catalogue | None = None
        self._catalogue_at = 0.0
        self._catalogue_ttl = catalogue_ttl_seconds

    def token(self) -> str:
        now = int(time.time())
        claims = {"tenant": self.tenant, "iat": now, "exp": now + self._token_ttl}
        return jwt.encode(claims, self._secret, algorithm="HS256")

    async def _request(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        headers = {"Authorization": self.token()}
        try:
            response = await self._http.request(
                method, f"{self.base_url}{path}", headers=headers, **kwargs
            )
        except httpx.HTTPError as exc:
            raise CubeError(f"cannot reach the semantic layer: {exc.__class__.__name__}") from exc
        try:
            body = response.json()
        except ValueError:
            body = {}
        if response.status_code >= 400:
            raise CubeError(f"semantic layer error {response.status_code}: {body.get('error', '')}")
        return body

    async def catalogue(self, refresh: bool = False) -> Catalogue:
        stale = time.monotonic() - self._catalogue_at > self._catalogue_ttl
        if self._catalogue is None or stale or refresh:
            self._catalogue = parse_catalogue(await self._request("GET", "/meta"))
            self._catalogue_at = time.monotonic()
        return self._catalogue

    async def load(
        self, query: dict[str, Any], timeout_seconds: float = 60, poll_seconds: float = 0.5
    ) -> list[dict[str, Any]]:
        """Run a query. Cube answers "Continue wait" while it's still working; ask again."""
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
