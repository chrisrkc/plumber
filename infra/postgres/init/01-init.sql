-- Plumber bootstrap: databases and roles.
-- Runs once, when the Postgres volume is empty (docker-entrypoint-initdb.d).
-- Passwords come from the container environment, which comes from .env.
-- Tenant schemas are not created here: the pipeline creates them as the plumber role.
--
-- What: creates the three application roles (plumber, dagster, cube_reader) and the two
--   databases (warehouse, dagster), and locks down default access to them.
-- Why: ADR 0004 (docs/adr/0004-storage-postgres.md): one Postgres server holds the warehouse
--   and Dagster's metadata, with one role per job so each service gets only the access it
--   needs (AGENTS.md, "Database roles": don't widen these).
-- Component: Postgres container start, first time only. The official postgres image runs
--   every *.sql file in /docker-entrypoint-initdb.d with psql, as the superuser postgres
--   (POSTGRES_USER), connected to the postgres database, on a temporary server that listens
--   on the Unix socket only. The compose healthcheck connects over TCP, so the postgres
--   service stays unhealthy, and nothing that depends on it starts, until this has finished.
--   On later starts the data directory is not empty and the image skips this file entirely.
-- Used by: compose.yaml, which bind-mounts infra/postgres/init/ read-only at
--   /docker-entrypoint-initdb.d and passes the three password variables to the postgres
--   service. `just up` triggers it on a fresh volume (first run, or after `just nuke`).
-- Uses: env vars PLUMBER_DB_PASSWORD, DAGSTER_DB_PASSWORD and CUBE_DB_PASSWORD (set in .env,
--   documented in .env.example). Roles created here are used by: plumber in
--   pipelines/src/plumber/ingest.py (dlt) and transform/profiles.yml (dbt); dagster in
--   pipelines/dagster.yaml; cube_reader in the cube service (compose.yaml) and the grants in
--   transform/dbt_project.yml and transform/macros/grant_gold_usage.sql.
--
-- Changing a password in .env later does NOT update the role: this file never runs again.
-- Either run ALTER ROLE with the new password as the superuser (`just psql`), or delete the
-- volume (`just nuke`, which deletes all data) so it runs again on the next `just up`.

-- psql meta-commands: copy each password from the environment into a psql variable. The
-- CREATE ROLE statements below insert them as quoted string literals, so a password never
-- appears in this file.
\getenv plumber_pw PLUMBER_DB_PASSWORD
\getenv dagster_pw DAGSTER_DB_PASSWORD
\getenv cube_pw CUBE_DB_PASSWORD

-- plumber: writes the warehouse (dlt loads, dbt builds).
-- Owner of the warehouse database (below), which lets it create a tenant's schemas the first
-- time dlt or dbt runs for it: the layers <tenant>_bronze (dlt), <tenant>_silver and
-- <tenant>_gold (dbt), and the technical <tenant>_bronze_staging (dlt) and <tenant>_audit
-- (dbt tests) (ADR 0012). Used by dagster-code, the one-off pipelines service and the smoke
-- test.
CREATE ROLE plumber LOGIN PASSWORD :'plumber_pw';
-- dagster: owns Dagster's run, event and schedule storage.
-- Used by dagster-code, dagster-webserver and dagster-daemon (pipelines/dagster.yaml).
-- Dagster creates its own tables in the dagster database on first start. It cannot
-- connect to warehouse (see the REVOKE below).
CREATE ROLE dagster LOGIN PASSWORD :'dagster_pw';
-- cube_reader: read-only. dbt grants it access to <tenant>_gold only.
-- Used by the cube service. Here it only gets CONNECT on warehouse; dbt adds USAGE on the
-- exact <tenant>_gold schema (on-run-end hook) and SELECT on each Gold table (+grants) after
-- every build. Bronze, Silver and the technical schemas stay unreadable to it. Tenant
-- separation at read time is Cube's job (the tenant in the API token picks the schema).
CREATE ROLE cube_reader LOGIN PASSWORD :'cube_pw';

-- warehouse: every tenant's data, one schema per tenant and layer (ADR 0005, ADR 0012).
CREATE DATABASE warehouse OWNER plumber;
-- dagster: Dagster's instance storage (runs, events, schedules), kept apart from tenant data.
CREATE DATABASE dagster OWNER dagster;

-- Nobody connects to a database unless granted.
-- By default PUBLIC (every role) may connect to any database and create temporary tables
-- in it. Revoking that leaves only each database's owner and the superuser, plus the
-- explicit grant below.
REVOKE ALL ON DATABASE warehouse FROM PUBLIC;
REVOKE ALL ON DATABASE dagster FROM PUBLIC;
-- The only cross-role access: Cube's reader may connect to the warehouse.
GRANT CONNECT ON DATABASE warehouse TO cube_reader;

-- Switch the session to the warehouse database for the statement below (psql meta-command).
\connect warehouse
-- Nothing lives in public; tenant data goes in <tenant>_* schemas.
-- Removes PUBLIC's default USAGE on the public schema (Postgres 15+ already withholds
-- CREATE), so cube_reader can't use it either. dlt and dbt always write to tenant schemas.
REVOKE ALL ON SCHEMA public FROM PUBLIC;
