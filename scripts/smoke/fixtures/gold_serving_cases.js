// Real Cube API checks over a wholly synthetic Gold table. No external network.
const assert = require('node:assert/strict');
const jwt = require('jsonwebtoken');
const base = 'http://127.0.0.1:4000/cubejs-api/v1';
let checks = 0;
function token(tenant) {
  return jwt.sign({ tenant, footballAnalytics: true }, process.env.CUBEJS_API_SECRET, { expiresIn: 120 });
}
async function request(endpoint, tenant, query) {
  const response = await fetch(`${base}/${endpoint}`, {
    method: query ? 'POST' : 'GET',
    headers: { Authorization: token(tenant), 'Content-Type': 'application/json' },
    ...(query ? { body: JSON.stringify({ query }) } : {}),
    signal: AbortSignal.timeout(10000),
  });
  return { status: response.status, body: await response.json() };
}
async function load(query) {
  for (let attempt = 0; attempt < 30; attempt++) {
    const r = await request('load', 'case_tenant', query);
    if (r.body.error === 'Continue wait') { await new Promise(resolve => setTimeout(resolve, 200)); continue; }
    assert.equal(r.status, 200, JSON.stringify(r.body));
    assert.ok(!r.body.error, JSON.stringify(r.body));
    return r.body.data;
  }
  throw new Error('Bounded Cube query timed out');
}
async function main() {
  let meta;
  for (let i = 0; i < 40; i++) {
    try { meta = await request('meta', 'case_tenant'); if (meta.status === 200) break; } catch (_) {}
    await new Promise(resolve => setTimeout(resolve, 250));
  }
  assert.equal(meta?.status, 200, JSON.stringify(meta)); checks++;
  const publicCubes = meta.body.cubes.filter(c => c.public !== false);
  const view = publicCubes.find(c => c.name === 'football');
  assert.ok(view); assert.equal(view.measures.length, 7); checks++;
  assert.ok(view.measures.every(m => m.description && m.meta?.unit)); checks++;
  const measures = view.measures.map(m => m.name);
  const [totals] = await load({ measures });
  for (const [member, expected] of Object.entries({ evaluated_fixtures: 15, eligible_fixtures: 4,
    excluded_fixtures: 11, home_wins: 2, draws: 1, away_wins: 1, played_goals: 9 })) {
    assert.equal(Number(totals[`football.${member}`]), expected); checks++;
  }
  const reasons = await load({ measures: ['football.evaluated_fixtures'], dimensions: ['football.eligibility_state'] });
  assert.equal(reasons.reduce((sum, r) => sum + Number(r['football.evaluated_fixtures']), 0), 15); checks++;
  const [unknownGoals] = await load({ measures: ['football.played_goals'],
    filters: [{ member: 'football.eligibility_state', operator: 'notEquals', values: ['eligible'] }] });
  assert.equal(unknownGoals['football.played_goals'], null); checks++;
  const evidence = await load({ dimensions: ['football.fixture_key', 'football.evidence_id', 'football.analysis_kind'] });
  assert.equal(evidence.length, 15); assert.ok(evidence.every(r => r['football.analysis_kind'] === 'retrospective')); checks++;
  const empty = await request('meta', 'empty_tenant');
  assert.equal(empty.status, 200); assert.equal(empty.body.cubes.filter(c => c.public !== false).length, 0); checks++;
  const denied = await request('load', 'empty_tenant', { measures: ['football.eligible_fixtures'] });
  assert.ok(denied.status >= 400 || denied.body.error); checks++;
  const privateCube = await request('load', 'case_tenant', { measures: ['football_outcomes.eligible_fixtures'] });
  assert.ok(privateCube.status >= 400 || privateCube.body.error); checks++;
  const unknown = await request('meta', 'missing_tenant'); assert.equal(unknown.status, 403); checks++;
  console.log(`${checks} real Cube API checks passed`);
}
main().catch(error => { console.error(error.message); process.exitCode = 1; });
