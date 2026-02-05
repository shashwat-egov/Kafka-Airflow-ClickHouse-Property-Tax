"""
Property Tax Pipeline DAG

Orchestrates the transformation of raw JSON events from Kafka into
CollapsingMergeTree tables and refreshes analytical marts.

Responsibilities:
1. Read raw events by logical date window
2. Parse JSON and flatten nested arrays
3. Detect INSERT vs UPDATE operations
4. Generate +1/-1 rows for CollapsingMergeTree
5. Batch insert into ClickHouse
6. Run mart refresh queries

Design Principles:
- Idempotent: Safe to re-run
- Deterministic windowing
- Batch inserts only
- No UPDATE/DELETE statements
- No FINAL clause in mart queries
"""

import os
import sys
import logging
from datetime import datetime, timedelta
from typing import List, Dict, Any
import uuid

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago

# Add plugins to path
sys.path.insert(0, '/opt/airflow/plugins')

from transformers.clickhouse_client import ClickHouseClient
from transformers.property_transformer import PropertyTransformer
from transformers.demand_transformer import DemandTransformer

logger = logging.getLogger(__name__)

# Default arguments
default_args = {
    'owner': 'property_tax',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

# Configuration
BATCH_SIZE = 10000
CLICKHOUSE_CONFIG = {
    'host': os.getenv('CLICKHOUSE_HOST', 'clickhouse'),
    'port': int(os.getenv('CLICKHOUSE_PORT', 8123)),
    'user': os.getenv('CLICKHOUSE_USER', 'admin'),
    'password': os.getenv('CLICKHOUSE_PASSWORD', 'admin123'),
    'database': os.getenv('CLICKHOUSE_DB', 'property_tax'),
}


def get_time_window(ds: str, **context) -> Dict[str, datetime]:
    """
    Get the time window for processing based on execution date.
    Uses deterministic windowing for idempotency.
    """
    execution_date = datetime.strptime(ds, '%Y-%m-%d')
    window_start = execution_date
    window_end = execution_date + timedelta(days=1)

    return {
        'start': window_start,
        'end': window_end
    }


def process_property_events(**context) -> Dict[str, int]:
    """
    Process property events from raw store to CollapsingMergeTree tables.
    """
    ds = context['ds']
    batch_id = f"property_{ds}_{uuid.uuid4().hex[:8]}"
    time_window = get_time_window(ds)

    logger.info(f"Processing property events for {ds}, batch_id: {batch_id}")
    logger.info(f"Time window: {time_window['start']} to {time_window['end']}")

    with ClickHouseClient(**CLICKHOUSE_CONFIG) as ch_client:
        transformer = PropertyTransformer(clickhouse_client=ch_client)

        # Fetch unprocessed events
        events = ch_client.get_unprocessed_events(
            table='property_event_raw',
            batch_size=BATCH_SIZE,
            min_time=time_window['start'],
            max_time=time_window['end']
        )

        if not events:
            logger.info("No property events to process")
            return {'properties': 0, 'units': 0, 'owners': 0, 'addresses': 0}

        logger.info(f"Processing {len(events)} property events")

        # Transform events
        property_rows, unit_rows, owner_rows, address_rows = transformer.batch_transform(events)

        # Batch insert into CollapsingMergeTree tables
        counts = {
            'properties': ch_client.batch_insert('property_ch', property_rows) if property_rows else 0,
            'units': ch_client.batch_insert('unit_ch', unit_rows) if unit_rows else 0,
            'owners': ch_client.batch_insert('owner_ch', owner_rows) if owner_rows else 0,
            'addresses': ch_client.batch_insert('address_ch', address_rows) if address_rows else 0,
        }

        # Mark events as processed
        event_ids = [str(e['event_id']) for e in events]
        ch_client.mark_events_processed(
            table='property_event_raw',
            event_ids=event_ids,
            processing_time=datetime.now()
        )

        # Update processing state
        ch_client.update_processing_state(
            entity_type='property',
            last_processed_time=time_window['end'],
            last_processed_event_id=event_ids[-1] if event_ids else '',
            batch_id=batch_id,
            records_processed=len(events)
        )

        logger.info(f"Property processing complete: {counts}")
        return counts


def process_demand_events(**context) -> Dict[str, int]:
    """
    Process demand events from raw store to CollapsingMergeTree tables.
    """
    ds = context['ds']
    batch_id = f"demand_{ds}_{uuid.uuid4().hex[:8]}"
    time_window = get_time_window(ds)

    logger.info(f"Processing demand events for {ds}, batch_id: {batch_id}")
    logger.info(f"Time window: {time_window['start']} to {time_window['end']}")

    with ClickHouseClient(**CLICKHOUSE_CONFIG) as ch_client:
        transformer = DemandTransformer(clickhouse_client=ch_client)

        events = ch_client.get_unprocessed_events(
            table='demand_event_raw',
            batch_size=BATCH_SIZE,
            min_time=time_window['start'],
            max_time=time_window['end']
        )

        if not events:
            logger.info("No demand events to process")
            return {'demands': 0, 'demand_details': 0}

        logger.info(f"Processing {len(events)} demand events")

        demand_rows, detail_rows = transformer.batch_transform(events)

        counts = {
            'demands': ch_client.batch_insert('demand_ch', demand_rows) if demand_rows else 0,
            'demand_details': ch_client.batch_insert('demand_detail_ch', detail_rows) if detail_rows else 0,
        }

        event_ids = [str(e['event_id']) for e in events]
        ch_client.mark_events_processed(
            table='demand_event_raw',
            event_ids=event_ids,
            processing_time=datetime.now()
        )

        ch_client.update_processing_state(
            entity_type='demand',
            last_processed_time=time_window['end'],
            last_processed_event_id=event_ids[-1] if event_ids else '',
            batch_id=batch_id,
            records_processed=len(events)
        )

        logger.info(f"Demand processing complete: {counts}")
        return counts


def refresh_mart_property_counts(**context):
    """
    Refresh mart_property_counts_by_category using sum(sign) semantics.
    No FINAL clause used.
    """
    logger.info("Refreshing mart_property_counts_by_category")

    query = """
        INSERT INTO mart_property_counts_by_category
        SELECT
            tenant_id,
            usage_category,
            property_type,
            status,
            toUInt64(sum(sign)) AS property_count,
            sum(land_area * sign) AS total_land_area,
            sum(super_built_up_area * sign) AS total_built_up_area,
            now64(3) AS refresh_time
        FROM property_ch
        GROUP BY tenant_id, usage_category, property_type, status
        HAVING sum(sign) > 0
    """

    with ClickHouseClient(**CLICKHOUSE_CONFIG) as ch_client:
        ch_client.execute(query)
        logger.info("mart_property_counts_by_category refreshed")


def refresh_mart_new_properties_by_fy(**context):
    """
    Refresh mart_new_properties_by_fy.
    """
    logger.info("Refreshing mart_new_properties_by_fy")

    query = """
        INSERT INTO mart_new_properties_by_fy
        SELECT
            tenant_id,
            financial_year,
            toMonth(created_time) AS month,
            usage_category,
            toUInt64(sum(sign)) AS property_count,
            sum(land_area * sign) AS total_land_area,
            now64(3) AS refresh_time
        FROM property_ch
        WHERE financial_year != ''
        GROUP BY tenant_id, financial_year, month, usage_category
        HAVING sum(sign) > 0
    """

    with ClickHouseClient(**CLICKHOUSE_CONFIG) as ch_client:
        ch_client.execute(query)
        logger.info("mart_new_properties_by_fy refreshed")


def refresh_mart_demand_by_tax_head(**context):
    """
    Refresh mart_demand_by_tax_head.
    """
    logger.info("Refreshing mart_demand_by_tax_head")

    query = """
        INSERT INTO mart_demand_by_tax_head
        SELECT
            tenant_id,
            financial_year,
            tax_head_code,
            tax_head_category,
            toUInt64(sum(sign)) AS demand_count,
            sum(tax_amount * sign) AS total_tax_amount,
            sum(collection_amount * sign) AS total_collected_amount,
            sum((tax_amount - collection_amount) * sign) AS pending_amount,
            now64(3) AS refresh_time
        FROM demand_detail_ch
        WHERE financial_year != ''
        GROUP BY tenant_id, financial_year, tax_head_code, tax_head_category
        HAVING sum(sign) > 0
    """

    with ClickHouseClient(**CLICKHOUSE_CONFIG) as ch_client:
        ch_client.execute(query)
        logger.info("mart_demand_by_tax_head refreshed")


def refresh_mart_collections_by_month(**context):
    """
    Refresh mart_collections_by_month.
    """
    logger.info("Refreshing mart_collections_by_month")

    query = """
        INSERT INTO mart_collections_by_month
        SELECT
            tenant_id,
            financial_year,
            toYear(last_modified_time) AS collection_year,
            toMonth(last_modified_time) AS collection_month,
            business_service,
            sum(d.total_demand * d.sign) AS total_demand_amount,
            sum(d.total_collected * d.sign) AS total_collected_amount,
            if(sum(d.total_demand * d.sign) > 0,
               toDecimal32(sum(d.total_collected * d.sign) * 100 / sum(d.total_demand * d.sign), 2),
               0) AS collection_percentage,
            toUInt64(sum(d.sign)) AS demand_count,
            toUInt64(countIf(d.is_payment_completed = true AND d.sign = 1)) AS fully_paid_count,
            now64(3) AS refresh_time
        FROM (
            SELECT
                dem.tenant_id,
                dem.demand_id,
                dem.financial_year,
                dem.last_modified_time,
                dem.business_service,
                dem.is_payment_completed,
                dem.sign,
                sum(det.tax_amount * det.sign) AS total_demand,
                sum(det.collection_amount * det.sign) AS total_collected
            FROM demand_ch dem
            LEFT JOIN demand_detail_ch det
                ON dem.tenant_id = det.tenant_id
                AND dem.demand_id = det.demand_id
            GROUP BY
                dem.tenant_id,
                dem.demand_id,
                dem.financial_year,
                dem.last_modified_time,
                dem.business_service,
                dem.is_payment_completed,
                dem.sign
            HAVING sum(dem.sign) > 0
        ) d
        WHERE financial_year != ''
        GROUP BY
            tenant_id,
            financial_year,
            collection_year,
            collection_month,
            business_service
        HAVING sum(d.sign) > 0
    """

    with ClickHouseClient(**CLICKHOUSE_CONFIG) as ch_client:
        ch_client.execute(query)
        logger.info("mart_collections_by_month refreshed")


def refresh_mart_defaulters(**context):
    """
    Refresh mart_defaulters with pending payment information.
    """
    logger.info("Refreshing mart_defaulters")

    query = """
        INSERT INTO mart_defaulters
        SELECT
            p.tenant_id,
            p.property_id,
            d.consumer_code,
            o.name AS owner_name,
            o.mobile_number AS owner_mobile,
            a.locality_name,
            p.ward_code,
            d.financial_year,
            sum(dd.tax_amount * dd.sign) AS total_demand_amount,
            sum(dd.collection_amount * dd.sign) AS total_collected_amount,
            sum((dd.tax_amount - dd.collection_amount) * dd.sign) AS pending_amount,
            toUInt32(dateDiff('day', d.tax_period_to, today())) AS days_overdue,
            toDate('1970-01-01') AS last_payment_date,
            now64(3) AS refresh_time
        FROM property_ch p
        INNER JOIN (
            SELECT tenant_id, property_id, owner_uuid, name, mobile_number
            FROM owner_ch
            WHERE is_primary_owner = true
            GROUP BY tenant_id, property_id, owner_uuid, name, mobile_number
            HAVING sum(sign) > 0
        ) o ON p.tenant_id = o.tenant_id AND p.property_id = o.property_id
        LEFT JOIN address_ch a ON p.tenant_id = a.tenant_id AND p.property_id = a.property_id
        INNER JOIN (
            SELECT *
            FROM demand_ch
            WHERE is_payment_completed = false
            GROUP BY tenant_id, demand_id, property_id, consumer_code, business_service,
                     tax_period_from, tax_period_to, bill_expiry_time, financial_year,
                     status, is_payment_completed, minimum_amount_payable, payer_name,
                     payer_mobile, payer_email, created_time, last_modified_time,
                     created_by, last_modified_by, version, sign
            HAVING sum(sign) > 0
        ) d ON p.tenant_id = d.tenant_id AND p.property_id = d.property_id
        INNER JOIN demand_detail_ch dd
            ON d.tenant_id = dd.tenant_id AND d.demand_id = dd.demand_id
        WHERE p.status = 'ACTIVE'
        GROUP BY
            p.tenant_id,
            p.property_id,
            d.consumer_code,
            o.name,
            o.mobile_number,
            a.locality_name,
            p.ward_code,
            d.financial_year,
            d.tax_period_to
        HAVING sum(p.sign) > 0 AND sum((dd.tax_amount - dd.collection_amount) * dd.sign) > 0
    """

    with ClickHouseClient(**CLICKHOUSE_CONFIG) as ch_client:
        ch_client.execute(query)
        logger.info("mart_defaulters refreshed")


def refresh_mart_property_by_locality(**context):
    """
    Refresh mart_property_by_locality.
    """
    logger.info("Refreshing mart_property_by_locality")

    query = """
        INSERT INTO mart_property_by_locality
        SELECT
            p.tenant_id,
            p.locality_code,
            a.locality_name,
            p.ward_code,
            toUInt64(sum(p.sign)) AS property_count,
            toUInt64(sumIf(p.sign, p.status = 'ACTIVE')) AS active_property_count,
            toUInt64(sum(u.unit_count)) AS total_units,
            sum(p.land_area * p.sign) AS total_land_area,
            sum(p.super_built_up_area * p.sign) AS total_built_up_area,
            toUInt64(sumIf(p.sign, p.usage_category = 'RESIDENTIAL')) AS residential_count,
            toUInt64(sumIf(p.sign, p.usage_category = 'COMMERCIAL')) AS commercial_count,
            toUInt64(sumIf(p.sign, p.usage_category = 'MIXED')) AS mixed_count,
            now64(3) AS refresh_time
        FROM property_ch p
        LEFT JOIN (
            SELECT tenant_id, property_id, toUInt64(sum(sign)) AS unit_count
            FROM unit_ch
            GROUP BY tenant_id, property_id
            HAVING sum(sign) > 0
        ) u ON p.tenant_id = u.tenant_id AND p.property_id = u.property_id
        LEFT JOIN (
            SELECT tenant_id, property_id, locality_name
            FROM address_ch
            GROUP BY tenant_id, property_id, locality_name
            HAVING sum(sign) > 0
        ) a ON p.tenant_id = a.tenant_id AND p.property_id = a.property_id
        GROUP BY p.tenant_id, p.locality_code, a.locality_name, p.ward_code
        HAVING sum(p.sign) > 0
    """

    with ClickHouseClient(**CLICKHOUSE_CONFIG) as ch_client:
        ch_client.execute(query)
        logger.info("mart_property_by_locality refreshed")


def refresh_mart_revenue_dashboard(**context):
    """
    Refresh mart_revenue_dashboard with daily summary.
    """
    logger.info("Refreshing mart_revenue_dashboard")
    ds = context['ds']

    query = f"""
        INSERT INTO mart_revenue_dashboard
        SELECT
            p.tenant_id,
            COALESCE(d.financial_year, '') AS financial_year,
            toDate('{ds}') AS report_date,
            toUInt64(sum(p.sign)) AS total_properties,
            toUInt64(COALESCE(sum(d.demand_count), 0)) AS total_demands,
            COALESCE(sum(d.total_demand), 0) AS total_demand_amount,
            COALESCE(sum(d.total_collected), 0) AS total_collected_amount,
            if(COALESCE(sum(d.total_demand), 0) > 0,
               toDecimal32(COALESCE(sum(d.total_collected), 0) * 100 / sum(d.total_demand), 2),
               0) AS collection_efficiency,
            toUInt64(sumIf(p.sign, p.financial_year = d.financial_year)) AS new_properties_this_fy,
            toUInt64(COALESCE(sum(d.pending_count), 0)) AS pending_demands,
            COALESCE(sum(d.pending_amount), 0) AS pending_amount,
            now64(3) AS refresh_time
        FROM property_ch p
        LEFT JOIN (
            SELECT
                tenant_id,
                financial_year,
                toUInt64(sum(sign)) AS demand_count,
                sum(total_demand * sign) AS total_demand,
                sum(total_collected * sign) AS total_collected,
                toUInt64(countIf(is_payment_completed = false AND sign = 1)) AS pending_count,
                sum((total_demand - total_collected) * sign) AS pending_amount
            FROM (
                SELECT
                    dem.tenant_id,
                    dem.financial_year,
                    dem.is_payment_completed,
                    dem.sign,
                    sum(det.tax_amount) AS total_demand,
                    sum(det.collection_amount) AS total_collected
                FROM demand_ch dem
                LEFT JOIN demand_detail_ch det
                    ON dem.tenant_id = det.tenant_id
                    AND dem.demand_id = det.demand_id
                GROUP BY dem.tenant_id, dem.demand_id, dem.financial_year, dem.is_payment_completed, dem.sign
                HAVING sum(dem.sign) > 0
            )
            GROUP BY tenant_id, financial_year
        ) d ON p.tenant_id = d.tenant_id
        GROUP BY p.tenant_id, d.financial_year
        HAVING sum(p.sign) > 0
    """

    with ClickHouseClient(**CLICKHOUSE_CONFIG) as ch_client:
        ch_client.execute(query)
        logger.info("mart_revenue_dashboard refreshed")


def refresh_mart_owner_analytics(**context):
    """
    Refresh mart_owner_analytics.
    """
    logger.info("Refreshing mart_owner_analytics")

    query = """
        INSERT INTO mart_owner_analytics
        SELECT
            o.tenant_id,
            o.owner_type,
            p.ownership_category,
            toUInt64(count(DISTINCT o.owner_uuid)) AS owner_count,
            toUInt64(count(DISTINCT o.property_id)) AS property_count,
            toUInt64(countIf(o.is_primary_owner = true)) AS primary_owner_count,
            toUInt64(sum(o.sign)) AS total_properties_owned,
            toDecimal32(sum(o.sign) / count(DISTINCT o.owner_uuid), 2) AS avg_properties_per_owner,
            now64(3) AS refresh_time
        FROM owner_ch o
        INNER JOIN (
            SELECT tenant_id, property_id, ownership_category
            FROM property_ch
            GROUP BY tenant_id, property_id, ownership_category
            HAVING sum(sign) > 0
        ) p ON o.tenant_id = p.tenant_id AND o.property_id = p.property_id
        GROUP BY o.tenant_id, o.owner_type, p.ownership_category
        HAVING sum(o.sign) > 0
    """

    with ClickHouseClient(**CLICKHOUSE_CONFIG) as ch_client:
        ch_client.execute(query)
        logger.info("mart_owner_analytics refreshed")


# Create the DAG
with DAG(
    'property_tax_pipeline',
    default_args=default_args,
    description='Property Tax analytical pipeline with CollapsingMergeTree',
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
    tags=['property_tax', 'clickhouse', 'analytics'],
    max_active_runs=1,
) as dag:

    start = EmptyOperator(task_id='start')

    # Entity processing tasks
    process_properties = PythonOperator(
        task_id='process_property_events',
        python_callable=process_property_events,
        provide_context=True,
    )

    process_demands = PythonOperator(
        task_id='process_demand_events',
        python_callable=process_demand_events,
        provide_context=True,
    )

    entities_complete = EmptyOperator(task_id='entities_complete')

    # Mart refresh tasks
    refresh_property_counts = PythonOperator(
        task_id='refresh_mart_property_counts',
        python_callable=refresh_mart_property_counts,
        provide_context=True,
    )

    refresh_new_properties = PythonOperator(
        task_id='refresh_mart_new_properties_by_fy',
        python_callable=refresh_mart_new_properties_by_fy,
        provide_context=True,
    )

    refresh_demand_tax_head = PythonOperator(
        task_id='refresh_mart_demand_by_tax_head',
        python_callable=refresh_mart_demand_by_tax_head,
        provide_context=True,
    )

    refresh_collections = PythonOperator(
        task_id='refresh_mart_collections_by_month',
        python_callable=refresh_mart_collections_by_month,
        provide_context=True,
    )

    refresh_defaulters_task = PythonOperator(
        task_id='refresh_mart_defaulters',
        python_callable=refresh_mart_defaulters,
        provide_context=True,
    )

    refresh_locality = PythonOperator(
        task_id='refresh_mart_property_by_locality',
        python_callable=refresh_mart_property_by_locality,
        provide_context=True,
    )

    refresh_revenue = PythonOperator(
        task_id='refresh_mart_revenue_dashboard',
        python_callable=refresh_mart_revenue_dashboard,
        provide_context=True,
    )

    refresh_owners = PythonOperator(
        task_id='refresh_mart_owner_analytics',
        python_callable=refresh_mart_owner_analytics,
        provide_context=True,
    )

    end = EmptyOperator(task_id='end')

    # Define task dependencies
    start >> [process_properties, process_demands] >> entities_complete

    entities_complete >> [
        refresh_property_counts,
        refresh_new_properties,
        refresh_demand_tax_head,
        refresh_collections,
        refresh_defaulters_task,
        refresh_locality,
        refresh_revenue,
        refresh_owners,
    ] >> end
