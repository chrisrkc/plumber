"""Plumber MCP server: metrics from the semantic layer, for one tenant.

What: Marks `plumber_mcp` as a package. It has no code of its own.
Why: The serving layer is a separate Python package (ADR 0010, docs/adr/0010-serving-mcp.md)
    so the MCP side stays thin and swappable, as AGENTS.md asks, and shares no code with the
    pipelines.
Component: the `mcp` container (server) and the `mcp-test` container (unit tests). Installed
    into /opt/venv at image build time by `uv sync` (serving/Dockerfile).
Used by: serving/pyproject.toml (`[tool.hatch.build.targets.wheel] packages` and the
    `[project.scripts]` entry points plumber_mcp.server:main and plumber_mcp.check:main);
    serving/tests/test_server.py imports its modules.
Uses: nothing. The modules are:
    config.py  settings from the environment; the tenant is fixed here.
    cube.py    Cube REST client: per-request tenant token, catalogue of public views, queries.
    server.py  the MCP server and its one tool, get_metric.
    check.py   end-to-end check with a real MCP client (`just mcp-check`).
"""
