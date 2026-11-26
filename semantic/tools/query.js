// Ask Cube's REST API for invoiced revenue over time, as one tenant. Runs inside the cube
// container:
//   docker compose exec cube node tools/query.js <tenant> [granularity]   (just metric)
// Granularity: day, week, month (default), quarter or year.

const jwt = require('jsonwebtoken');

const [tenant, granularity = 'month'] = process.argv.slice(2);
if (!tenant) {
  console.error('usage: node tools/query.js <tenant> [granularity]');
  process.exit(2);
}

const token = jwt.sign({ tenant }, process.env.CUBEJS_API_SECRET, {
  algorithm: 'HS256',
  expiresIn: '5m',
});

const query = {
  measures: ['finance.invoiced_revenue'],
  timeDimensions: [{ dimension: 'finance.issued_date', granularity }],
  order: { 'finance.issued_date': 'asc' },
};

async function load() {
  const url = `http://localhost:4000/cubejs-api/v1/load?query=${encodeURIComponent(JSON.stringify(query))}`;
  // Cube answers "Continue wait" while a query is still running; ask again.
  for (let attempt = 0; attempt < 60; attempt += 1) {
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
