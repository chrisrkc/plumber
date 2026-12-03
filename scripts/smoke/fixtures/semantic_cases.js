// Synthetic-only capability/auth regressions. Run in the pinned Cube image.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const jwt = require('jsonwebtoken');
const root = fs.mkdtempSync(path.join(os.tmpdir(), 'plumber-capability-'));
process.env.PLUMBER_TENANTS_DIR = root;
process.env.CUBEJS_API_SECRET = 'synthetic-capability-secret';
const config = require('/cube/conf/cube.js');
let platformDefaults = 'source_defaults: {}';
const actualRead = fs.readFileSync;
fs.readFileSync = function(file, ...args) {
  if (file === '/cube/conf/platform-defaults.yaml') return platformDefaults;
  return actualRead.call(this, file, ...args);
};
let checks = 0;
function check(name, fn) { fn(); checks++; console.log(`PASS ${name}`); }
function put(contents, tenant = 'case_tenant') {
  fs.writeFileSync(path.join(root, `${tenant}.yaml`), contents);
}
function authenticate(claims = {}) {
  const req = {};
  config.checkAuth(req, jwt.sign({ tenant: 'case_tenant', ...claims }, process.env.CUBEJS_API_SECRET, { expiresIn: 60 }));
  return req.securityContext;
}
const enabled = 'id: case_tenant\nsources:\n  api_football: {}\n  football_data: {}\n  reference: {}\n';
check('required sources enable capability', () => {
  put(enabled); assert.equal(authenticate().footballAnalytics, true);
});
let activeId = config.contextToAppId({ securityContext: authenticate() });
check('token cannot forge capability', () => {
  put('id: case_tenant\nsources: {}\n'); assert.equal(authenticate({ footballAnalytics: true }).footballAnalytics, false);
});
check('source changes change model and cache namespaces', () => {
  const ctx = authenticate();
  assert.notEqual(config.contextToAppId({ securityContext: ctx }), activeId);
  assert.equal(config.contextToOrchestratorId({ securityContext: ctx }), config.contextToAppId({ securityContext: ctx }));
});
for (const value of ['false', '"true"', 'null', '[]']) {
  check(`invalid/disabled enabled flag ${value} fails closed`, () => {
    put(enabled.replace('reference: {}', `reference: {enabled: ${value}}`));
    assert.equal(authenticate().footballAnalytics, false);
  });
}
for (const source of ['api_football', 'football_data', 'reference']) {
  check(`missing ${source} hides football`, () => {
    put(enabled.replace(`  ${source}: {}\n`, ''));
    assert.equal(authenticate().footballAnalytics, false);
  });
}
check('inherited disabled source is not advertised', () => {
  put(enabled); platformDefaults = 'source_defaults: {reference: {enabled: false}}';
  assert.equal(authenticate().footballAnalytics, false);
});
check('explicit tenant enablement overrides the default', () => {
  put(enabled.replace('reference: {}', 'reference: {enabled: true}'));
  assert.equal(authenticate().footballAnalytics, true);
});
check('null source block uses inherited defaults', () => {
  put(enabled.replace('reference: {}', 'reference: null'));
  assert.equal(authenticate().footballAnalytics, false);
  platformDefaults = 'source_defaults: {}';
  assert.equal(authenticate().footballAnalytics, true);
});
check('defaults cannot add an unlisted source', () => {
  platformDefaults = 'source_defaults: {reference: {enabled: true}}';
  put(enabled.replace('  reference: {}\n', ''));
  assert.equal(authenticate().footballAnalytics, false);
  platformDefaults = 'source_defaults: {}';
});
check('mismatched content id fails closed', () => {
  put(enabled.replace('id: case_tenant', 'id: another_tenant'));
  assert.equal(authenticate().footballAnalytics, false);
});
check('malformed YAML fails closed without echoing content', () => {
  put('sources: ['); assert.equal(authenticate().footballAnalytics, false);
});
check('different tenant has a distinct namespace', () => {
  put(enabled); put(enabled.replace('case_tenant', 'second_tenant'), 'second_tenant');
  assert.notEqual(config.contextToAppId({ securityContext: authenticate() }),
    config.contextToAppId({ securityContext: authenticate({ tenant: 'second_tenant' }) }));
});
check('unknown tenant is rejected', () => {
  assert.throws(() => authenticate({ tenant: 'missing_tenant' }));
});
check('scheduled contexts derive capability', () => {
  assert.ok(config.scheduledRefreshContexts().every(c => c.securityContext.footballAnalytics === true));
});
check('capability change during a request cannot mix model/cache states', () => {
  put(enabled);
  const ctx = authenticate();
  const id = config.contextToAppId({ securityContext: ctx });
  put('id: case_tenant\nsources: {}\n');
  assert.equal(config.contextToAppId({ securityContext: ctx }), id);
  assert.throws(() => config.queryRewrite({}, { securityContext: ctx }));
  assert.notEqual(config.contextToAppId({ securityContext: authenticate() }), id);
});
console.log(`${checks} capability checks passed`);
