// Print a short-lived Cube API token for one tenant. Runs inside the cube container,
// where CUBEJS_API_SECRET is set:
//   docker compose exec cube node tools/token.js <tenant> [minutes]     (just cube-token)

const jwt = require('jsonwebtoken');

const [tenant, minutes = '60'] = process.argv.slice(2);
if (!tenant) {
  console.error('usage: node tools/token.js <tenant> [minutes]');
  process.exit(2);
}

process.stdout.write(
  jwt.sign({ tenant }, process.env.CUBEJS_API_SECRET, {
    algorithm: 'HS256',
    expiresIn: `${Number(minutes)}m`,
  }) + '\n',
);
