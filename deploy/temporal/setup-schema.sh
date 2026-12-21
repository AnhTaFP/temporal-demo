#!/bin/sh
# Creates the Temporal server's databases and applies its schema. Safe to run
# again: existing databases are kept and only newer schema versions apply.
set -eu

export SQL_PLUGIN=postgres12
export SQL_HOST="${SQL_HOST:-postgres}"
export SQL_PORT="${SQL_PORT:-5432}"
export SQL_USER="${SQL_USER:-temporal}"
export SQL_PASSWORD="${SQL_PASSWORD:-temporal}"
SCHEMA_DIR=/etc/temporal/schema/postgresql/v12

until nc -z "$SQL_HOST" "$SQL_PORT"; do
  echo "waiting for postgres at $SQL_HOST:$SQL_PORT..."
  sleep 1
done

setup() {
  db="$1"; dir="$2"
  echo "==> $db"
  # -q: do not fail when the database or version table already exists.
  temporal-sql-tool -q --db "$db" create-database
  temporal-sql-tool -q --db "$db" setup-schema -v 0.0
  temporal-sql-tool --db "$db" update-schema -d "$SCHEMA_DIR/$dir/versioned"
}

setup temporal temporal
setup temporal_visibility visibility
echo "Temporal schema is ready."
