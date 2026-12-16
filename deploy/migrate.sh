#!/bin/sh
set -eu

for file in /migrations/*.sql; do
    version=$(basename "$file")
    echo "Checking migration $version"
    psql -X -q -v ON_ERROR_STOP=1 -v migration="$version" "$DATABASE_URL" <<SQL
BEGIN;
SELECT pg_advisory_xact_lock(505190517);
CREATE TABLE IF NOT EXISTS app_schema_migrations (version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now());
SELECT EXISTS(SELECT 1 FROM app_schema_migrations WHERE version=:'migration') AS applied \gset
\if :applied
\else
\i $file
INSERT INTO app_schema_migrations(version) VALUES (:'migration');
\endif
COMMIT;
SQL
done
