// Print a short-lived Cube API token for one tenant. Runs inside the cube container,
// where CUBEJS_API_SECRET is set:
//   docker compose exec cube node tools/token.js <tenant> [minutes]     (just cube-token)
//
// What: Signs and prints a JWT whose payload is `{ tenant }`, valid for [minutes] (default 60).
// Why: To call Cube's REST API by hand (curl, a notebook, Postman) as one tenant, without
//   copying CUBE_API_SECRET out of .env or installing anything on the host. ADR 0009 explains
//   the token-based tenancy; semantic/README.md shows the recipe.
// Component: the `cube` container. Copied to /cube/conf/tools/ at image build time
//   (semantic/Dockerfile); run on demand with `docker compose exec`.
// Used by: the justfile recipe `cube-token` (`just cube-token demo_alpha`, which passes no
//   minutes, so 60). Use the output as the Authorization header against
//   http://localhost:4000/cubejs-api/v1 (port from CUBE_PORT in .env).
// Uses: env var CUBEJS_API_SECRET (compose.yaml sets it from CUBE_API_SECRET); the
//   jsonwebtoken module from the Cube image.
//
// Security: the token is a bearer credential for that tenant's metrics until it expires; it
// cannot be revoked early. This script does not check that the tenant exists: checkAuth in
// semantic/cube.js does that when the token is used (403 for an unknown tenant).

const jwt = require('jsonwebtoken');

const [tenant, minutes = '60'] = process.argv.slice(2);
if (!tenant) {
  console.error('usage: node tools/token.js <tenant> [minutes]');
  process.exit(2);
}
// Whole minutes, 1 to 1440 (a day). Anything else (a typo such as "6o", 0, a fraction) is
// refused here rather than signed into a token with a broken or surprising lifetime.
if (!/^[0-9]+$/.test(minutes) || Number(minutes) < 1 || Number(minutes) > 1440) {
  console.error(`minutes must be a whole number from 1 to 1440, got ${JSON.stringify(minutes)}`);
  process.exit(2);
}

// Same algorithm and payload shape as the MCP server's tokens (serving/src/plumber_mcp/cube.py);
// only the lifetime differs. jsonwebtoken adds `iat` and `exp` from expiresIn.
process.stdout.write(
  jwt.sign({ tenant }, process.env.CUBEJS_API_SECRET, {
    algorithm: 'HS256',
    expiresIn: `${Number(minutes)}m`,
  }) + '\n',
);
