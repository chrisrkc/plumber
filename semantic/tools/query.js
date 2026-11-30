// Ask Cube's REST API, as one tenant, what metrics exist, or for one metric over time. Runs
// inside the cube container:
//   docker compose exec cube node tools/query.js <tenant>                          (just metric)
//   docker compose exec cube node tools/query.js <tenant> <view.measure> [granularity]
// Granularity: day, week, month (default), quarter or year.
//
// What: A small command-line client that mints a token for one tenant and either lists the
//   public views and their measures (no measure given; says so when the catalogue is empty),
//   or asks for one measure by period, using the first time dimension of the measure's view,
//   and prints a table with a total.
// Why: A quick way to see the semantic layer exactly as an API client would, without the MCP
//   server and without any host tools (AGENTS.md: nothing runs on the host but Docker, git and
//   just). It names no metric itself, so it works with any model, including an empty one
//   (docs/adr/0015-test-isolation-and-empty-catalogue.md). See semantic/README.md, ADR 0009.
// Component: the `cube` container. Copied to /cube/conf/tools/ at image build time
//   (semantic/Dockerfile); run on demand with `docker compose exec`.
// Used by: the justfile recipe `metric` (`just metric <tenant> [view.measure] [granularity]`).
// Uses: env var CUBEJS_API_SECRET (set in the cube container by compose.yaml from
//   CUBE_API_SECRET); the jsonwebtoken module from the Cube image; Cube's own REST endpoints
//   /cubejs-api/v1/meta and /load on localhost:4000 inside the container. Access is still
//   checked by semantic/cube.js, so an unknown tenant gets 403 here too.

const jwt = require('jsonwebtoken');

const [tenant, measure, granularity = 'month'] = process.argv.slice(2);
if (!tenant) {
  console.error('usage: node tools/query.js <tenant> [view.measure] [granularity]');
  process.exit(2);
}

// The same kind of token the MCP server sends: HS256, payload `{ tenant }`, signed with the
// shared secret. Five minutes is plenty; checkAuth in cube.js rejects it after.
const token = jwt.sign({ tenant }, process.env.CUBEJS_API_SECRET, {
  algorithm: 'HS256',
  expiresIn: '5m',
});
const BASE = 'http://localhost:4000/cubejs-api/v1';

// GET a Cube endpoint, retrying while Cube answers "Continue wait" (up to 60 x 1 s).
async function get(path) {
  for (let attempt = 0; attempt < 60; attempt += 1) {
    // The bare JWT goes in the Authorization header, as checkAuth in cube.js expects.
    const response = await fetch(`${BASE}${path}`, { headers: { Authorization: token } });
    const body = await response.json();
    if (body.error === 'Continue wait') {
      await new Promise((resolve) => setTimeout(resolve, 1000));
      continue;
    }
    if (!response.ok || body.error) {
      throw new Error(`${response.status}: ${body.error || JSON.stringify(body)}`);
    }
    return body;
  }
  throw new Error('timed out waiting for Cube');
}

// Public views only, as the MCP server sees them (private cubes are left out).
async function views() {
  const meta = await get('/meta');
  return (meta.cubes || []).filter((c) => c.type === 'view' && c.public !== false);
}

async function list() {
  const found = await views();
  if (found.length === 0) {
    console.log(`${tenant}: no metrics are defined yet (the semantic layer has no public views)`);
    return;
  }
  for (const view of found) {
    console.log(`${view.name}: ${view.description || ''}`.trim());
    for (const m of view.measures || []) {
      const unit = m.meta && m.meta.unit ? ` (${m.meta.unit})` : '';
      console.log(`  ${m.name}${unit}  ${m.shortTitle || m.title || ''}`);
    }
  }
}

async function query() {
  const viewName = measure.split('.', 1)[0];
  const view = (await views()).find((v) => v.name === viewName);
  if (!view || !(view.measures || []).some((m) => m.name === measure)) {
    throw new Error(`unknown measure ${measure}; run without a measure to list them`);
  }
  // The view's first time dimension dates the measure (the MCP server uses the same rule).
  const time = (view.dimensions || []).find((d) => d.type === 'time');
  const q = { measures: [measure] };
  if (time) {
    q.timeDimensions = [{ dimension: time.name, granularity }];
    q.order = { [time.name]: 'asc' };
  }
  const body = await get(`/load?query=${encodeURIComponent(JSON.stringify(q))}`);
  const key = time ? `${time.name}.${granularity}` : null;
  let total = 0;
  console.log(`${tenant}: ${measure}${time ? ` by ${granularity}` : ''}`);
  for (const row of body.data) {
    const value = Number(row[measure]);
    total += value;
    // Cube returns the period as a timestamp string; print the date part only.
    const label = key ? String(row[key]).slice(0, 10) : 'all';
    console.log(`  ${label.padEnd(10)}  ${value.toFixed(2).padStart(14)}`);
  }
  console.log(`  ${'total'.padEnd(10)}  ${total.toFixed(2).padStart(14)}`);
}

(measure ? query() : list()).catch((error) => {
  console.error(`error: ${error.message}`);
  process.exit(1);
});
