#!/bin/bash
# Creates one login role per service. Runs once, when the database is initialised.
set -euo pipefail
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
  -v intake="$INTAKE_DB_PASSWORD" -v gateway="$GATEWAY_DB_PASSWORD" -v reconciler="$RECONCILER_DB_PASSWORD" \
  -v analyst="$ANALYST_DB_PASSWORD" <<'SQL'
CREATE ROLE intake LOGIN PASSWORD :'intake';
CREATE ROLE gateway LOGIN PASSWORD :'gateway';
CREATE ROLE reconciler LOGIN PASSWORD :'reconciler';
CREATE ROLE analyst LOGIN PASSWORD :'analyst';
SQL
