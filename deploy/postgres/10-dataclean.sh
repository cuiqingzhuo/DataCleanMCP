#!/bin/sh
set -eu

psql -X --set ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  --set app_password="$APP_DB_PASSWORD" --set scheduler_password="$SCHEDULER_DB_PASSWORD" <<'SQL'
CREATE ROLE dataclean_app LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD :'app_password';
CREATE ROLE dataclean_scheduler LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD :'scheduler_password';
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
\i /docker-entrypoint-initdb.d/app-schema.sql.inc
\i /docker-entrypoint-initdb.d/app-rls.sql.inc
SQL
