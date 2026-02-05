#!/usr/bin/env python3
"""
Run ClickHouse migrations via HTTP interface.
Use this when clickhouse-client is not available.
"""

import os
import sys
import glob
import argparse

try:
    import clickhouse_connect
except ImportError:
    print("Error: clickhouse-connect not installed")
    print("Install with: pip install clickhouse-connect")
    sys.exit(1)


def run_migrations(host: str, port: int, user: str, password: str, migrations_dir: str):
    """Run all migrations in order."""

    print("=" * 60)
    print("Running ClickHouse Migrations")
    print("=" * 60)
    print(f"Host: {host}:{port}")
    print(f"User: {user}")
    print("=" * 60)

    # Connect to ClickHouse (without database initially)
    client = clickhouse_connect.get_client(
        host=host,
        port=port,
        username=user,
        password=password,
    )

    # Get sorted migration files
    migration_files = sorted(glob.glob(os.path.join(migrations_dir, '*.sql')))

    if not migration_files:
        print(f"No migration files found in {migrations_dir}")
        return

    for migration_file in migration_files:
        filename = os.path.basename(migration_file)
        print(f"\nRunning: {filename}")
        print("-" * 60)

        with open(migration_file, 'r') as f:
            sql_content = f.read()

        # Split by semicolons and execute each statement
        statements = [s.strip() for s in sql_content.split(';') if s.strip()]

        for i, statement in enumerate(statements):
            # Skip comments-only statements
            lines = [l for l in statement.split('\n') if l.strip() and not l.strip().startswith('--')]
            if not lines:
                continue

            try:
                client.command(statement)
                print(f"  Statement {i + 1}: OK")
            except Exception as e:
                # Some statements might fail if objects already exist
                error_msg = str(e)
                if 'already exists' in error_msg.lower():
                    print(f"  Statement {i + 1}: Skipped (already exists)")
                else:
                    print(f"  Statement {i + 1}: ERROR - {error_msg}")
                    raise

        print(f"Completed: {filename}")

    print("\n" + "=" * 60)
    print("All migrations completed successfully!")
    print("=" * 60)


def main():
    parser = argparse.ArgumentParser(description='Run ClickHouse migrations')
    parser.add_argument('--host', default=os.getenv('CLICKHOUSE_HOST', 'localhost'), help='ClickHouse host')
    parser.add_argument('--port', type=int, default=int(os.getenv('CLICKHOUSE_PORT', 8123)), help='ClickHouse HTTP port')
    parser.add_argument('--user', default=os.getenv('CLICKHOUSE_USER', 'admin'), help='ClickHouse user')
    parser.add_argument('--password', default=os.getenv('CLICKHOUSE_PASSWORD', 'admin123'), help='ClickHouse password')
    parser.add_argument('--migrations-dir', default='./migrations', help='Migrations directory')

    args = parser.parse_args()

    # Resolve migrations directory
    script_dir = os.path.dirname(os.path.abspath(__file__))
    migrations_dir = os.path.join(script_dir, '..', 'migrations')
    if args.migrations_dir != './migrations':
        migrations_dir = args.migrations_dir

    migrations_dir = os.path.abspath(migrations_dir)

    try:
        run_migrations(
            host=args.host,
            port=args.port,
            user=args.user,
            password=args.password,
            migrations_dir=migrations_dir
        )
    except Exception as e:
        print(f"\nError: {e}")
        sys.exit(1)


if __name__ == '__main__':
    main()
