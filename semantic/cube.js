// Cube configuration: one tenant per API token.
//
// checkAuth verifies each token (HS256, signed with CUBEJS_API_SECRET) and requires a
// `tenant` claim that is a valid id with a config file in the tenants folder. Anything
// else gets 403 before a model is compiled or a query runs. The token's payload becomes
// the security context; `tenant` picks the schema the data model reads (model/cubes/).
// Each tenant gets its own compiled model and its own query queue and cache.

const fs = require('fs');
const path = require('path');
const jwt = require('jsonwebtoken');
const { CubejsHandlerError } = require('@cubejs-backend/api-gateway');

// Same rule as pipelines/src/plumber/tenants.py and the dbt schema macro.
const TENANT_ID = /^[a-z][a-z0-9_]{1,30}$/;
const TENANTS_DIR = process.env.PLUMBER_TENANTS_DIR || '/cube/tenants';

function forbidden(message) {
  return new CubejsHandlerError(403, 'Forbidden', message);
}

function knownTenants() {
  return fs.readdirSync(TENANTS_DIR)
    .filter((name) => name.endsWith('.yaml'))
    .map((name) => path.basename(name, '.yaml'))
    .filter((name) => TENANT_ID.test(name));
}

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

module.exports = {
  checkAuth: (req, auth) => {
    if (!auth) {
      throw forbidden("Authorization header isn't set");
    }
    let payload;
    try {
      payload = jwt.verify(auth, process.env.CUBEJS_API_SECRET, { algorithms: ['HS256'] });
    } catch (error) {
      throw forbidden('Invalid token');
    }
    tenantOf(payload);
    req.securityContext = payload;
  },

  // Separate compiled data model per tenant (sql_table depends on the tenant).
  contextToAppId: ({ securityContext }) => `plumber_${tenantOf(securityContext)}`,
  // Separate query queue and cache per tenant.
  contextToOrchestratorId: ({ securityContext }) => `plumber_${tenantOf(securityContext)}`,
  // Belt and braces: every query re-checks the tenant.
  queryRewrite: (query, { securityContext }) => {
    tenantOf(securityContext);
    return query;
  },
  // Contexts for background refreshes (none run in v0: there are no pre-aggregations).
  scheduledRefreshContexts: () => knownTenants().map((tenant) => ({ securityContext: { tenant } })),
};
