-- Plumber bootstrap: databases and roles.
-- Runs once, when the Postgres volume is empty (docker-entrypoint-initdb.d).
-- Passwords come from the container environment, which comes from .env.
-- Tenant schemas are not created here: the pipeline creates them as the plumber role.

\getenv plumber_pw PLUMBER_DB_PASSWORD
\getenv dagster_pw DAGSTER_DB_PASSWORD
\getenv cube_pw CUBE_DB_PASSWORD

-- plumber: writes the warehouse (dlt loads, dbt builds).
CREATE ROLE plumber LOGIN PASSWORD :'plumber_pw';
-- dagster: owns Dagster's run, event and schedule storage.
CREATE ROLE dagster LOGIN PASSWORD :'dagster_pw';
-- cube_reader: read-only. dbt grants it SELECT on <tenant>_marts only.
CREATE ROLE cube_reader LOGIN PASSWORD :'cube_pw';

CREATE DATABASE warehouse OWNER plumber;
CREATE DATABASE dagster OWNER dagster;

-- Nobody connects to a database unless granted.
REVOKE ALL ON DATABASE warehouse FROM PUBLIC;
REVOKE ALL ON DATABASE dagster FROM PUBLIC;
GRANT CONNECT ON DATABASE warehouse TO cube_reader;

\connect warehouse
-- Nothing lives in public; tenant data goes in <tenant>_* schemas.
REVOKE ALL ON SCHEMA public FROM PUBLIC;
