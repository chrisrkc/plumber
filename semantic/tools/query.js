// Ask Cube's REST API for invoiced revenue over time, as one tenant. Runs inside the cube
// container:
//   docker compose exec cube node tools/query.js <tenant> [granularity]   (just metric)
// Granularity: day, week, month (default), quarter or year.
//
// What: A small command-line client that mints a token for one tenant, asks Cube for
//   finance.invoiced_revenue by period and prints a table with a total.
// Why: A quick way to see a metric through the semantic layer exactly as an API client would,
//   without the MCP server and without any host tools (AGENTS.md: nothing runs on the host but
//   Docker, git and just). See semantic/README.md and ADR 0009.
// Component: the `cube` container. Copied to /cube/conf/tools/ at image build time
//   (semantic/Dockerfile); run on demand with `docker compose exec`.
// Used by: the justfile recipe `metric` (`just metric demo_alpha [granularity]`).
// Uses: env var CUBEJS_API_SECRET (set in the cube container by compose.yaml from
//   CUBE_API_SECRET); the jsonwebtoken module from the Cube image; Cube's own REST endpoint
//   /cubejs-api/v1/load on localhost:4000 inside the container; the finance view
//   (semantic/model/views/finance.yml). Access is still checked by semantic/cube.js, so an
//   unknown tenant gets 403 here too.

const jwt = require('jsonwebtoken');

const [tenant, granularity = 'month'] = process.argv.slice(2);
if (!tenant) {
  console.error('usage: node tools/query.js <tenant> [granularity]');
  process.exit(2);
}

// The same kind of token the MCP server sends: HS256, payload `{ tenant }`, signed with the
// shared secret. Five minutes is plenty for one query; checkAuth in cube.js rejects it after.
const token = jwt.sign({ tenant }, process.env.CUBEJS_API_SECRET, {
  algorithm: 'HS256',
  expiresIn: '5m',
});

// A Cube REST query by member name only: no SQL and no tenant. The tenant is in the token.
// The granularity is passed to Cube as given; this script doesn't check it.
const query = {
  measures: ['finance.invoiced_revenue'],
  timeDimensions: [{ dimension: 'finance.issued_date', granularity }],
  order: { 'finance.issued_date': 'asc' },
};

async function load() {
  // GET with the query JSON in the URL. (The MCP server and smoke test POST it instead.)
  const url = `http://localhost:4000/cubejs-api/v1/load?query=${encodeURIComponent(JSON.stringify(query))}`;
  // Cube answers "Continue wait" while a query is still running; ask again.
  // Up to 60 attempts, one second apart.
  for (let attempt = 0; attempt < 60; attempt += 1) {
    // The bare JWT goes in the Authorization header, as checkAuth in cube.js expects.
    const response = await fetch(url, { headers: { Authorization: token } });
    const body = await response.json();
    if (body.error === 'Continue wait') {
      await new Promise((resolve) => setTimeout(resolve, 1000));
      continue;
    }
    if (!response.ok || body.error) {
      throw new Error(`${response.status}: ${body.error || JSON.stringify(body)}`);
    }
    return body.data;
  }
  throw new Error('timed out waiting for Cube');
}

load()
  .then((rows) => {
    // Cube returns the period under `<time dimension>.<granularity>` as a timestamp string;
    // only the date part (first 10 characters) is printed. Values come back as strings.
    const key = `finance.issued_date.${granularity}`;
    let total = 0;
    console.log(`${tenant}: invoiced revenue (net, EUR) by ${granularity}`);
    for (const row of rows) {
      const value = Number(row['finance.invoiced_revenue']);
      total += value;
      console.log(`  ${String(row[key]).slice(0, 10)}  ${value.toFixed(2).padStart(12)}`);
    }
    console.log(`  ${'total'.padEnd(10)}  ${total.toFixed(2).padStart(12)}`);
  })
  .catch((error) => {
    console.error(`error: ${error.message}`);
    process.exit(1);
  });
