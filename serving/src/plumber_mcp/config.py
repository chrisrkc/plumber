"""Settings from the environment. The tenant is fixed here, never chosen by a client."""

import os
import re
from dataclasses import dataclass

# Same rule as the pipelines, dbt and Cube.
TENANT_ID = re.compile(r"^[a-z][a-z0-9_]{1,30}$")


class ConfigError(ValueError):
    pass


@dataclass(frozen=True)
class Settings:
    tenant: str
    cube_api_url: str
    cube_api_secret: str
    host: str = "0.0.0.0"
    port: int = 8000
    allowed_hosts: tuple[str, ...] = ("localhost:*", "127.0.0.1:*")
    token_ttl_seconds: int = 300


def load_settings(env: dict[str, str] | None = None) -> Settings:
    env = dict(os.environ if env is None else env)

    tenant = env.get("PLUMBER_MCP_TENANT", "")
    if not TENANT_ID.match(tenant) or tenant.startswith("pg_"):
        raise ConfigError(f"PLUMBER_MCP_TENANT must be a valid tenant id, got {tenant!r}")

    secret = env.get("CUBE_API_SECRET", "")
    if len(secret) < 32:
        raise ConfigError("CUBE_API_SECRET must be set and at least 32 characters long")

    url = env.get("CUBE_API_URL", "http://cube:4000/cubejs-api/v1").rstrip("/")
    hosts = tuple(
        h.strip() for h in env.get("MCP_ALLOWED_HOSTS", "localhost:*,127.0.0.1:*").split(",")
        if h.strip()
    )
    return Settings(
        tenant=tenant,
        cube_api_url=url,
        cube_api_secret=secret,
        host=env.get("MCP_HOST", "0.0.0.0"),
        port=int(env.get("MCP_PORT", "8000")),
        allowed_hosts=hosts,
    )
