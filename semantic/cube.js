// Cube configuration: one tenant per API token.
//
// checkAuth verifies each token (HS256, signed with CUBEJS_API_SECRET) and requires a
// `tenant` claim that is a valid id with a config file in the tenants folder. Anything
// else gets 403 before a model is compiled or a query runs. The token's payload becomes
// the security context; `tenant` picks the schema the data model reads (model/cubes/).
// Each tenant gets its own compiled model and its own query queue and cache.
// With no tenant files every token is refused; with no cubes or views (Phase 0) a valid
// tenant gets an empty catalogue from /meta.
//
// What: Cube's configuration file. It decides who may query (checkAuth) and keeps every
//   tenant's compiled model, query queue and cache apart.
// Why: Plumber is multi-tenant and the semantic layer must never let one tenant's request
//   read another tenant's data. The tenant is taken only from a signed token, never from the
//   query itself (ADR 0009, docs/adr/0009-semantic-layer-cube.md; tenancy in ADR 0005).
// Component: the `cube` container. Copied to /cube/conf/cube.js at image build time
//   (semantic/Dockerfile); Cube loads it at startup and calls these hooks on every request.
// Used by: semantic/Dockerfile (COPY). Every client of Cube's REST API goes through it:
//   the MCP server (serving/src/plumber_mcp/cube.py), `just metric` (semantic/tools/query.js),
//   tokens from `just cube-token` (semantic/tools/token.js) and the smoke test
//   (scripts/smoke/smoke_test.py, which also checks that bad tokens get 403).
// Uses: env vars CUBEJS_API_SECRET (compose.yaml sets it from CUBE_API_SECRET in .env) and
//   PLUMBER_TENANTS_DIR (compose.yaml mounts the tenants folder read-only at /cube/tenants);
//   the tenant YAML files there (names for identity, required-source enablement for capability); the data model in
//   model/cubes/*.yml, which reads `securityContext.tenant` to pick `<tenant>_gold`; the
//   node modules jsonwebtoken and @cubejs-backend/api-gateway that ship in the Cube image.
//
// Request flow: checkAuth (verify token, check tenant) -> contextToAppId (pick the tenant's
// compiled model) -> queryRewrite (re-check tenant) -> contextToOrchestratorId (pick the
// tenant's queue and cache) -> SQL against `<tenant>_gold` as the read-only cube_reader role
// (docs/adr/0012-medallion-schemas.md: Cube reads Gold only).

const fs = require('fs');
const path = require('path');
const jwt = require('jsonwebtoken');
const YAML = require('yaml');
// Cube's own error type: throwing it from a hook makes the API answer with that HTTP status
// (403 here) instead of a generic 500.
const { CubejsHandlerError } = require('@cubejs-backend/api-gateway');

// Same rule as pipelines/src/plumber/tenants.py and the dbt schema macro.
// (Also serving/src/plumber_mcp/config.py and the smoke test. The tenant id ends up inside a
// schema name in SQL, so this pattern is what keeps it a safe identifier.)
// pipelines/tests/test_tenant_id_rule.py checks this copy matches tenants.py (`just test`).
const TENANT_ID = /^[a-z][a-z0-9_]{1,30}$/;
// compose.yaml sets PLUMBER_TENANTS_DIR=/cube/tenants and mounts ${TENANTS_DIR} there
// read-only; the fallback is the same path.
const TENANTS_DIR = process.env.PLUMBER_TENANTS_DIR || '/cube/tenants';

function forbidden(message) {
  return new CubejsHandlerError(403, 'Forbidden', message);
}

// Tenant ids that have a config file (<id>.yaml) in the mounted tenants folder. Only the file
// names matter here; the contents are for the pipelines. The folder is read on every call, so
// adding or removing a tenant file takes effect without restarting Cube. A missing folder
// means no tenants (every token refused), not a server error.
function knownTenants() {
  let names;
  try {
    names = fs.readdirSync(TENANTS_DIR);
  } catch (error) {
    if (error.code === 'ENOENT') return [];
    throw error;
  }
  return names
    .filter((name) => name.endsWith('.yaml'))
    .map((name) => path.basename(name, '.yaml'))
    .filter((name) => TENANT_ID.test(name));
}

// The single gate every hook below goes through: returns the tenant from a security context
// or throws 403. A tenant must (1) be a string, (2) match TENANT_ID, (3) not start with
// `pg_` (Postgres reserves that schema prefix; the pipelines reject it too) and (4) have a
// tenant config file. So a validly signed token for a made-up tenant still gets nothing.
function tenantOf(securityContext) {
  const tenant = securityContext && securityContext.tenant;
  if (typeof tenant !== 'string' || !TENANT_ID.test(tenant) || tenant.startsWith('pg_')) {
    throw forbidden('The token has no valid tenant');
  }
  if (!knownTenants().includes(tenant)) {
    throw forbidden('Unknown tenant');
  }
  return tenant;
}

// Only this capability is read here; Python remains the canonical config validator.
// Invalid/missing/disabled source settings fail closed. Never echo file contents.
function footballSourcesEnabled(tenant) {
  try {
    const file = path.join(TENANTS_DIR, `${tenant}.yaml`);
    const stat = fs.lstatSync(file);
    if (!stat.isFile() || stat.isSymbolicLink() || stat.size > 1024 * 1024) return false;
    const config = YAML.parse(fs.readFileSync(file, 'utf8'), { maxAliasCount: 20, logLevel: 'silent' });
    const defaults = YAML.parse(fs.readFileSync(path.join(__dirname, 'platform-defaults.yaml'), 'utf8'), { maxAliasCount: 20, logLevel: 'silent' }) || {};
    if (typeof defaults !== 'object' || Array.isArray(defaults)) return false;
    const sourceDefaults = defaults.source_defaults === undefined ? {} : defaults.source_defaults;
    if (!sourceDefaults || typeof sourceDefaults !== 'object' || Array.isArray(sourceDefaults)) return false;
    if (!config || config.id !== tenant || !config.sources || Array.isArray(config.sources)) return false;
    return ['api_football', 'football_data', 'reference'].every((name) => {
      if (!Object.hasOwn(config.sources, name)) return false;
      const source = config.sources[name] === null ? {} : config.sources[name];
      const inherited = sourceDefaults[name] === undefined ? {} : sourceDefaults[name];
      if (!source || typeof source !== 'object' || Array.isArray(source)
        || !inherited || typeof inherited !== 'object' || Array.isArray(inherited)) return false;
      const enabled = source.enabled === undefined ? inherited.enabled : source.enabled;
      return enabled === undefined || enabled === true;
    });
  } catch (_) {
    return false;
  }
}

function capabilityContext(securityContext) {
  const tenant = tenantOf(securityContext);
  return { ...securityContext, tenant, footballAnalytics: footballSourcesEnabled(tenant) };
}

function applicationId(securityContext) {
  const tenant = tenantOf(securityContext);
  // Use the same authenticated snapshot as COMPILE_CONTEXT. Re-reading configuration
  // here could pair an enabled compiled view with a disabled cache namespace.
  return `plumber_${tenant}_football_${securityContext.footballAnalytics === true ? '1' : '0'}`;
}

module.exports = {
  // Runs for every REST API request. `auth` is the Authorization header value; the clients
  // in this repo send the bare JWT. Replacing Cube's default check lets us insist on HS256
  // and on a valid tenant claim.
  checkAuth: (req, auth) => {
    if (!auth) {
      throw forbidden("Authorization header isn't set");
    }
    let payload;
    try {
      // Only HS256 is accepted, matching how every token in this repo is signed. jwt.verify
      // also rejects an expired token (`exp` claim), which is how the short lifetimes chosen
      // by the MCP server (5 minutes) and the tools/ scripts are enforced.
      payload = jwt.verify(auth, process.env.CUBEJS_API_SECRET, { algorithms: ['HS256'] });
    } catch (error) {
      // One generic message for every failure (bad signature, expired, malformed); the
      // reason is not echoed back to the caller.
      throw forbidden('Invalid token');
    }
    tenantOf(payload);
    // The whole payload becomes the security context. The data model reads
    // COMPILE_CONTEXT.securityContext.tenant from it (model/cubes/*.yml).
    req.securityContext = capabilityContext(payload);
  },

  // Separate compiled data model per tenant (sql_table depends on the tenant).
  // Without this, Cube could reuse one tenant's compiled model (and so its schema name) for
  // another tenant's request.
  contextToAppId: ({ securityContext }) => applicationId(securityContext),
  // Separate query queue and cache per tenant.
  // So a cached result for one tenant is never served to another. The cache and queue
  // live in memory (CUBEJS_CACHE_AND_QUEUE_DRIVER=memory in compose.yaml; no Cube Store).
  contextToOrchestratorId: ({ securityContext }) => applicationId(securityContext),
  // Belt and braces: every query re-checks the tenant.
  // The query is returned unchanged: tenant filtering is done by the schema in sql_table,
  // not by adding filters here.
  queryRewrite: (query, { securityContext }) => {
    const tenant = tenantOf(securityContext);
    if (securityContext.footballAnalytics === true && !footballSourcesEnabled(tenant)) {
      throw forbidden('Source capability changed; retry with a fresh request');
    }
    return query;
  },
  // Contexts for background refreshes (none run: there are no pre-aggregations).
  // One security context per known tenant (none with no tenant files), so a future refresh
  // worker would compile and refresh each tenant's model separately.
  scheduledRefreshContexts: () => knownTenants().map((tenant) => ({ securityContext: capabilityContext({ tenant }) })),
};
