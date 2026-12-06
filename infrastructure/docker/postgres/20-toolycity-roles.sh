#!/bin/sh
set -eu

: "${TOOLYCITY_DB_PASSWORD:?TOOLYCITY_DB_PASSWORD is required}"
: "${TOOLYCITY_MIGRATION_PASSWORD:?TOOLYCITY_MIGRATION_PASSWORD is required}"

psql --set=ON_ERROR_STOP=1 --no-password --username="$POSTGRES_USER" --dbname="$POSTGRES_DB" <<'SQL'
\getenv app_password TOOLYCITY_DB_PASSWORD
\getenv migration_password TOOLYCITY_MIGRATION_PASSWORD
\getenv database_name POSTGRES_DB

BEGIN;
CREATE ROLE toolycity_migrator LOGIN PASSWORD :'migration_password';
CREATE ROLE toolycity_app LOGIN PASSWORD :'app_password';
REVOKE ALL ON DATABASE :"database_name" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"database_name" TO toolycity_migrator, toolycity_app;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA toolycity AUTHORIZATION toolycity_migrator;
COMMIT;
SQL
