# Image: plumber-cube. Cube with Plumber's config and data model baked in.
#
# What: Builds the `plumber-cube:dev` image: the stock Cube Core image plus Plumber's tenancy
#   config (cube.js), data model (model/) and two helper scripts (tools/).
# Why: The semantic layer is where metrics are defined once for every tenant (ADR 0009,
#   docs/adr/0009-semantic-layer-cube.md). Baking the files into the image, rather than
#   bind-mounting them, means the image that runs is exactly what was built from the repo;
#   the cost is that a model change needs a rebuild (`just up` rebuilds).
# Component: Image build for the `cube` service in compose.yaml (build context ./semantic).
#   At run time the container serves Cube's REST API on port 4000 (published on
#   127.0.0.1:${CUBE_PORT}).
# Used by: compose.yaml service `cube` (`build.context: ./semantic`), so `just up` builds it.
#   `just metric` and `just cube-token` run the copied tools/ scripts inside this container
#   with `docker compose exec cube node tools/...`.
# Uses: the base image cubejs/cube (pinned tag, as AGENTS.md requires for images);
#   semantic/cube.js, semantic/model/, semantic/tools/. Tenant configs are NOT copied: compose
#   mounts the tenants folder read-only at /cube/tenants at run time (PLUMBER_TENANTS_DIR).
#   model/ holds no cubes or views in Phase 0 (only .gitkeep files, which Cube ignores), so
#   Cube serves an empty catalogue; the smoke stack mounts a synthetic fixture model over
#   /cube/conf/model instead (scripts/smoke/compose.smoke.yaml).

# Cube Core, pinned to an exact tag (ADR 0009 records this version). The image also ships the
# node modules cube.js and tools/ require (jsonwebtoken, @cubejs-backend/api-gateway).
FROM cubejs/cube:v1.6.78
# /cube/conf is where the Cube image looks for its config file (cube.js) and, by default,
# the data model folder (model/). The `node tools/...` commands in the justfile are run
# relative to this folder, which is why tools/ is copied next to them.
COPY semantic/cube.js /cube/conf/cube.js
COPY semantic/model /cube/conf/model
COPY semantic/tools /cube/conf/tools
# Same immutable platform defaults used by pipelines; required-source enablement merges
# under each tenant's explicit source block, matching the canonical Python loader.
COPY config/defaults.yaml /cube/conf/platform-defaults.yaml
