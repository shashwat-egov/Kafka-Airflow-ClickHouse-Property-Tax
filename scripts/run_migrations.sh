#!/bin/bash
# Run ClickHouse migrations in order

set -e

CLICKHOUSE_HOST="${CLICKHOUSE_HOST:-localhost}"
CLICKHOUSE_PORT="${CLICKHOUSE_PORT:-8123}"
CLICKHOUSE_USER="${CLICKHOUSE_USER:-admin}"
CLICKHOUSE_PASSWORD="${CLICKHOUSE_PASSWORD:-admin123}"

MIGRATIONS_DIR="$(dirname "$0")/../migrations"

echo "=============================================="
echo "Running ClickHouse Migrations"
echo "=============================================="
echo "Host: $CLICKHOUSE_HOST:$CLICKHOUSE_PORT"
echo "User: $CLICKHOUSE_USER"
echo "=============================================="

# Find and sort migration files
for migration in $(ls "$MIGRATIONS_DIR"/*.sql | sort); do
    filename=$(basename "$migration")
    echo ""
    echo "Running: $filename"
    echo "----------------------------------------------"

    clickhouse-client \
        --host "$CLICKHOUSE_HOST" \
        --port 9000 \
        --user "$CLICKHOUSE_USER" \
        --password "$CLICKHOUSE_PASSWORD" \
        --multiquery \
        < "$migration"

    echo "Completed: $filename"
done

echo ""
echo "=============================================="
echo "All migrations completed successfully!"
echo "=============================================="
