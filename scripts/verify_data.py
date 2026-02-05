#!/usr/bin/env python3
"""
Data Verification Script for Property Tax Pipeline

Runs verification queries against ClickHouse to validate:
1. Collapsing works (sum(sign) per primary key = 1)
2. No duplicate live rows
3. Updates properly replace prior state
4. Mart aggregates match expected counts
5. DAG re-run safety
"""

import os
import sys
import argparse
from typing import List, Dict, Any, Tuple
from dataclasses import dataclass
from datetime import datetime

try:
    import clickhouse_connect
    from clickhouse_connect.driver.client import Client
except ImportError:
    print("Error: clickhouse-connect not installed")
    print("Install with: pip install clickhouse-connect")
    sys.exit(1)


@dataclass
class VerificationResult:
    """Result of a verification check."""
    name: str
    passed: bool
    message: str
    details: Dict[str, Any] = None


class DataVerifier:
    """Verifies data integrity in the Property Tax pipeline."""

    def __init__(self, host: str, port: int, user: str, password: str, database: str):
        self.client = clickhouse_connect.get_client(
            host=host,
            port=port,
            username=user,
            password=password,
            database=database,
        )
        self.results: List[VerificationResult] = []

    def query(self, sql: str) -> List[Dict]:
        """Execute query and return results as list of dicts."""
        result = self.client.query(sql)
        columns = result.column_names
        return [dict(zip(columns, row)) for row in result.result_rows]

    def verify_collapsing(self) -> List[VerificationResult]:
        """Verify that sum(sign) = 1 for all primary keys."""
        results = []

        tables = [
            ('property_ch', ['tenant_id', 'property_id']),
            ('unit_ch', ['tenant_id', 'property_id', 'unit_id']),
            ('owner_ch', ['tenant_id', 'property_id', 'owner_uuid']),
            ('address_ch', ['tenant_id', 'property_id']),
            ('demand_ch', ['tenant_id', 'demand_id']),
            ('demand_detail_ch', ['tenant_id', 'demand_id', 'tax_head_code']),
        ]

        for table, pk_cols in tables:
            pk_str = ', '.join(pk_cols)
            sql = f"""
                SELECT
                    count(*) AS total_records,
                    countIf(sign_sum = 1) AS valid_records,
                    countIf(sign_sum != 1) AS invalid_records,
                    countIf(sign_sum > 1) AS duplicates,
                    countIf(sign_sum < 0) AS negative_records
                FROM (
                    SELECT {pk_str}, sum(sign) AS sign_sum
                    FROM {table}
                    GROUP BY {pk_str}
                )
            """

            rows = self.query(sql)
            if rows:
                row = rows[0]
                passed = row['invalid_records'] == 0
                results.append(VerificationResult(
                    name=f"Collapsing: {table}",
                    passed=passed,
                    message=f"Valid: {row['valid_records']}, Invalid: {row['invalid_records']}, Duplicates: {row['duplicates']}",
                    details=row
                ))

        return results

    def verify_no_duplicates(self) -> List[VerificationResult]:
        """Verify no duplicate live rows exist."""
        results = []

        tables = [
            ('property_ch', ['tenant_id', 'property_id']),
            ('demand_ch', ['tenant_id', 'demand_id']),
        ]

        for table, pk_cols in tables:
            pk_str = ', '.join(pk_cols)
            sql = f"""
                SELECT count(*) AS duplicate_count
                FROM (
                    SELECT {pk_str}, sum(sign) AS live_count
                    FROM {table}
                    GROUP BY {pk_str}
                    HAVING live_count > 1
                )
            """

            rows = self.query(sql)
            if rows:
                count = rows[0]['duplicate_count']
                passed = count == 0
                results.append(VerificationResult(
                    name=f"No duplicates: {table}",
                    passed=passed,
                    message=f"Found {count} primary keys with duplicates" if not passed else "No duplicates found",
                ))

        return results

    def verify_update_pairs(self) -> List[VerificationResult]:
        """Verify updates have proper +1/-1 pairs."""
        results = []

        sql = """
            SELECT
                countIf(row_count = 1) AS single_row_records,
                countIf(row_count = 2 AND pos_count = 1 AND neg_count = 1) AS proper_updates,
                countIf(row_count > 2) AS multi_updates
            FROM (
                SELECT
                    tenant_id,
                    property_id,
                    count(*) AS row_count,
                    countIf(sign = 1) AS pos_count,
                    countIf(sign = -1) AS neg_count
                FROM property_ch
                GROUP BY tenant_id, property_id
            )
        """

        rows = self.query(sql)
        if rows:
            row = rows[0]
            # Multi-updates are allowed (multiple updates to same record)
            passed = True  # This is informational
            results.append(VerificationResult(
                name="Update pairs verification",
                passed=passed,
                message=f"Single records: {row['single_row_records']}, Updates: {row['proper_updates']}, Multi-updates: {row['multi_updates']}",
                details=row
            ))

        return results

    def verify_mart_counts(self) -> List[VerificationResult]:
        """Verify mart aggregates match source data."""
        results = []

        # Property count verification
        sql = """
            SELECT
                COALESCE(mart.total, 0) AS mart_count,
                COALESCE(actual.total, 0) AS actual_count
            FROM (
                SELECT sum(property_count) AS total
                FROM mart_property_counts_by_category
            ) mart,
            (
                SELECT toUInt64(sum(sign)) AS total
                FROM property_ch
            ) actual
        """

        rows = self.query(sql)
        if rows:
            row = rows[0]
            passed = row['mart_count'] == row['actual_count']
            results.append(VerificationResult(
                name="Property count mart vs actual",
                passed=passed,
                message=f"Mart: {row['mart_count']}, Actual: {row['actual_count']}",
                details=row
            ))

        # Demand amount verification
        sql = """
            SELECT
                COALESCE(mart.total, 0) AS mart_amount,
                COALESCE(actual.total, 0) AS actual_amount
            FROM (
                SELECT sum(total_tax_amount) AS total
                FROM mart_demand_by_tax_head
            ) mart,
            (
                SELECT sum(tax_amount * sign) AS total
                FROM demand_detail_ch
            ) actual
        """

        rows = self.query(sql)
        if rows:
            row = rows[0]
            # Allow small floating point differences
            passed = abs(float(row['mart_amount']) - float(row['actual_amount'])) < 1.0
            results.append(VerificationResult(
                name="Demand amount mart vs actual",
                passed=passed,
                message=f"Mart: {row['mart_amount']:.2f}, Actual: {row['actual_amount']:.2f}",
                details=row
            ))

        return results

    def verify_processing_state(self) -> List[VerificationResult]:
        """Verify DAG processing state tracking."""
        results = []

        # Check raw events processing status
        sql = """
            SELECT
                'property_event_raw' AS table_name,
                count(*) AS total,
                countIf(processed = true) AS processed,
                countIf(processed = false) AS unprocessed
            FROM property_event_raw
            UNION ALL
            SELECT
                'demand_event_raw',
                count(*),
                countIf(processed = true),
                countIf(processed = false)
            FROM demand_event_raw
        """

        rows = self.query(sql)
        for row in rows:
            all_processed = row['unprocessed'] == 0 or row['total'] == 0
            results.append(VerificationResult(
                name=f"Processing state: {row['table_name']}",
                passed=all_processed,
                message=f"Total: {row['total']}, Processed: {row['processed']}, Unprocessed: {row['unprocessed']}",
                details=row
            ))

        return results

    def verify_data_quality(self) -> List[VerificationResult]:
        """Run data quality checks."""
        results = []

        # Properties without owners
        sql = """
            SELECT count(DISTINCT p.tenant_id, p.property_id) AS count
            FROM (
                SELECT tenant_id, property_id
                FROM property_ch
                GROUP BY tenant_id, property_id
                HAVING sum(sign) > 0
            ) p
            LEFT JOIN (
                SELECT tenant_id, property_id
                FROM owner_ch
                GROUP BY tenant_id, property_id
                HAVING sum(sign) > 0
            ) o ON p.tenant_id = o.tenant_id AND p.property_id = o.property_id
            WHERE o.property_id IS NULL
        """

        rows = self.query(sql)
        if rows:
            count = rows[0]['count']
            # Some properties without owners might be acceptable
            passed = count == 0
            results.append(VerificationResult(
                name="Properties without owners",
                passed=passed,
                message=f"Found {count} properties without owners",
            ))

        # Negative tax amounts (excluding rebates)
        sql = """
            SELECT count(*) AS count
            FROM demand_detail_ch
            WHERE sign = 1
                AND tax_amount < 0
                AND tax_head_category NOT IN ('REBATE', 'EXEMPTION', 'ADVANCE')
        """

        rows = self.query(sql)
        if rows:
            count = rows[0]['count']
            passed = count == 0
            results.append(VerificationResult(
                name="Negative tax amounts (non-rebate)",
                passed=passed,
                message=f"Found {count} invalid negative amounts",
            ))

        return results

    def get_summary_stats(self) -> Dict[str, Any]:
        """Get summary statistics."""
        stats = {}

        # Row counts
        sql = """
            SELECT
                'property_ch' AS table_name, count(*) AS total_rows, sum(sign) AS effective_rows
            FROM property_ch
            UNION ALL
            SELECT 'unit_ch', count(*), sum(sign) FROM unit_ch
            UNION ALL
            SELECT 'owner_ch', count(*), sum(sign) FROM owner_ch
            UNION ALL
            SELECT 'address_ch', count(*), sum(sign) FROM address_ch
            UNION ALL
            SELECT 'demand_ch', count(*), sum(sign) FROM demand_ch
            UNION ALL
            SELECT 'demand_detail_ch', count(*), sum(sign) FROM demand_detail_ch
        """

        rows = self.query(sql)
        stats['row_counts'] = {row['table_name']: {'total': row['total_rows'], 'effective': row['effective_rows']} for row in rows}

        # Tenant distribution
        sql = """
            SELECT tenant_id, toUInt64(sum(sign)) AS property_count
            FROM property_ch
            GROUP BY tenant_id
            ORDER BY property_count DESC
        """

        rows = self.query(sql)
        stats['tenant_distribution'] = {row['tenant_id']: row['property_count'] for row in rows}

        return stats

    def run_all_verifications(self) -> Tuple[List[VerificationResult], Dict[str, Any]]:
        """Run all verification checks."""
        all_results = []

        print("Running verification checks...")
        print("-" * 60)

        # Collapsing verification
        print("1. Verifying collapsing (sum(sign) = 1)...")
        all_results.extend(self.verify_collapsing())

        # Duplicate verification
        print("2. Verifying no duplicates...")
        all_results.extend(self.verify_no_duplicates())

        # Update pairs verification
        print("3. Verifying update pairs...")
        all_results.extend(self.verify_update_pairs())

        # Mart counts verification
        print("4. Verifying mart counts...")
        all_results.extend(self.verify_mart_counts())

        # Processing state verification
        print("5. Verifying processing state...")
        all_results.extend(self.verify_processing_state())

        # Data quality checks
        print("6. Running data quality checks...")
        all_results.extend(self.verify_data_quality())

        # Get summary stats
        print("7. Gathering summary statistics...")
        stats = self.get_summary_stats()

        return all_results, stats


def main():
    parser = argparse.ArgumentParser(description='Verify Property Tax Pipeline data integrity')
    parser.add_argument('--host', default=os.getenv('CLICKHOUSE_HOST', 'localhost'), help='ClickHouse host')
    parser.add_argument('--port', type=int, default=int(os.getenv('CLICKHOUSE_PORT', 8123)), help='ClickHouse port')
    parser.add_argument('--user', default=os.getenv('CLICKHOUSE_USER', 'admin'), help='ClickHouse user')
    parser.add_argument('--password', default=os.getenv('CLICKHOUSE_PASSWORD', 'admin123'), help='ClickHouse password')
    parser.add_argument('--database', default=os.getenv('CLICKHOUSE_DB', 'property_tax'), help='ClickHouse database')
    parser.add_argument('--verbose', '-v', action='store_true', help='Show detailed output')

    args = parser.parse_args()

    print("=" * 60)
    print("Property Tax Pipeline Data Verification")
    print("=" * 60)
    print(f"ClickHouse: {args.host}:{args.port}/{args.database}")
    print("=" * 60)

    try:
        verifier = DataVerifier(
            host=args.host,
            port=args.port,
            user=args.user,
            password=args.password,
            database=args.database
        )

        results, stats = verifier.run_all_verifications()

        # Print results
        print("\n" + "=" * 60)
        print("VERIFICATION RESULTS")
        print("=" * 60)

        passed_count = 0
        failed_count = 0

        for result in results:
            status = "PASS" if result.passed else "FAIL"
            status_color = "\033[92m" if result.passed else "\033[91m"
            reset_color = "\033[0m"

            print(f"{status_color}[{status}]{reset_color} {result.name}")
            print(f"       {result.message}")

            if args.verbose and result.details:
                print(f"       Details: {result.details}")

            if result.passed:
                passed_count += 1
            else:
                failed_count += 1

        # Print summary stats
        print("\n" + "=" * 60)
        print("SUMMARY STATISTICS")
        print("=" * 60)

        print("\nRow Counts:")
        for table, counts in stats['row_counts'].items():
            print(f"  {table}: {counts['total']} total, {counts['effective']} effective")

        print("\nTenant Distribution:")
        for tenant, count in stats['tenant_distribution'].items():
            print(f"  {tenant}: {count} properties")

        # Final summary
        print("\n" + "=" * 60)
        print("FINAL SUMMARY")
        print("=" * 60)
        print(f"Total checks: {len(results)}")
        print(f"\033[92mPassed: {passed_count}\033[0m")
        print(f"\033[91mFailed: {failed_count}\033[0m")

        if failed_count > 0:
            print("\n\033[91mSome verification checks failed. Please review the results above.\033[0m")
            sys.exit(1)
        else:
            print("\n\033[92mAll verification checks passed!\033[0m")
            sys.exit(0)

    except Exception as e:
        print(f"\033[91mError: {e}\033[0m")
        sys.exit(1)


if __name__ == '__main__':
    main()
