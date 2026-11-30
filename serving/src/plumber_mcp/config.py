"""Settings from the environment. The tenant is fixed here, never chosen by a client.

What: Reads and validates the MCP server's settings (tenant, Cube URL and secret, bind
    address, allowed Host headers) into an immutable `Settings` object. The tenant may be
    unset (empty MCP_TENANT): the server then starts in an explicit "unconfigured" state and
    refuses every metric call with a message saying so
    (docs/adr/0015-test-isolation-and-empty-catalogue.md).
Why: Tenant isolation in the serving layer rests on this: the server is bound to exactly one
    tenant by configuration, not by a tool argument (ADR 0010, "Tenant selection";
    AGENTS.md, "Tenant isolation"). Failing fast here means a misconfigured container never
    starts serving.
Component: the `mcp` container, at startup (server.main calls load_settings once). Also the
    `mcp-test` container, where tests build Settings directly or call load_settings with a dict.
Used by: plumber_mcp.server (load_settings in main; Settings type in build_server);
    serving/tests/test_server.py (bad tenant, short secret and host-list tests).
Uses: env vars set for the `mcp` service in compose.yaml:
    PLUMBER_MCP_TENANT  from MCP_TENANT in .env (default empty: no tenant configured).
    CUBE_API_SECRET     the HS256 key Cube verifies tokens with (semantic/cube.js).
    CUBE_API_URL        Cube's REST base URL inside the compose network.
    MCP_ALLOWED_HOSTS   Host headers accepted (DNS-rebinding protection).
    The bind address and port are not read from the environment: the server always listens on
    0.0.0.0:8000 inside the container, the port that serving/Dockerfile EXPOSEs and that the
    compose.yaml port mapping and healthcheck use. MCP_PORT in .env is only the *host* port
    compose publishes it on; it is never passed into the container.
"""

import os
import re
from dataclasses import dataclass

# Same rule as the pipelines, dbt and Cube.
# (pipelines/src/plumber/tenants.py, transform/macros/generate_schema_name.sql,
# semantic/cube.js and scripts/smoke/smoke_test.py. Cube applies the same check to the token
# this server sends, so a tenant that passes here can still be refused by Cube if it has no
# tenant config file.) pipelines/tests/test_tenant_id_rule.py checks this copy matches
# TENANT_ID_PATTERN in tenants.py, so keep it on one line in this exact form.
TENANT_ID = re.compile(r"^[a-z][a-z0-9_]{1,30}$")


class ConfigError(ValueError):
    """A required setting is missing or invalid. Raised at startup, before serving."""
    pass


@dataclass(frozen=True)
class Settings:
    """The server's configuration. Frozen, so nothing can change the tenant after startup."""

    # None when no tenant is configured: the server runs but serves no data.
    tenant: str | None
    cube_api_url: str
    cube_api_secret: str
    # Listen on every interface inside the container; compose publishes the port on
    # 127.0.0.1 only, so it is not reachable from other machines. Fixed (not read from the
    # environment) because the Dockerfile, port mapping and healthcheck all assume 8000.
    host: str = "0.0.0.0"
    port: int = 8000
    # Host header patterns accepted by the MCP transport (see server.main). The defaults cover
    # local clients; compose adds mcp:* so other containers (the smoke test) can connect.
    allowed_hosts: tuple[str, ...] = ("localhost:*", "127.0.0.1:*")
    # Lifetime of each token sent to Cube: 5 minutes (ADR 0010). Not read from the environment.
    # Tokens are minted per request, so a short lifetime costs nothing and limits the damage
    # of a leaked token.
    token_ttl_seconds: int = 300


def load_settings(env: dict[str, str] | None = None) -> Settings:
    """Build Settings from `env` (default: os.environ). Raises ConfigError on bad input.

    Tests pass a plain dict so they don't depend on the process environment.
    """
    env = dict(os.environ if env is None else env)

    # The tenant id becomes part of a Postgres schema name (<tenant>_gold) inside Cube, so it
    # must match the shared id rule. `pg_` is reserved by Postgres for system schemas. Empty
    # means "no tenant configured"; anything else that fails the rule stops the server. The
    # value is not echoed.
    tenant = env.get("PLUMBER_MCP_TENANT", "").strip() or None
    if tenant is not None and (not TENANT_ID.match(tenant) or tenant.startswith("pg_")):
        raise ConfigError("PLUMBER_MCP_TENANT must be empty or a valid tenant id")

    # Minimum length guards against an empty or trivially guessable HS256 key. The value is
    # never logged or put in an error message.
    secret = env.get("CUBE_API_SECRET", "")
    if len(secret) < 32:
        raise ConfigError("CUBE_API_SECRET must be set and at least 32 characters long")

    # Default matches compose.yaml. Trailing slash removed so paths like "/meta" join cleanly.
    url = env.get("CUBE_API_URL", "http://cube:4000/cubejs-api/v1").rstrip("/")
    # Comma-separated list; blanks and surrounding spaces are dropped.
    hosts = tuple(
        h.strip() for h in env.get("MCP_ALLOWED_HOSTS", "localhost:*,127.0.0.1:*").split(",")
        if h.strip()
    )
    return Settings(
        tenant=tenant,
        cube_api_url=url,
        cube_api_secret=secret,
        allowed_hosts=hosts,
    )
