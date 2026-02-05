"""
ClickHouse Client for batch operations

Handles connection management and batch inserts for the Property Tax pipeline.
"""

import os
import logging
from typing import List, Dict, Any, Optional
from datetime import datetime
import clickhouse_connect
from clickhouse_connect.driver.client import Client

logger = logging.getLogger(__name__)


class ClickHouseClient:
    """ClickHouse client wrapper for batch operations."""

    def __init__(
        self,
        host: Optional[str] = None,
        port: Optional[int] = None,
        user: Optional[str] = None,
        password: Optional[str] = None,
        database: Optional[str] = None
    ):
        self.host = host or os.getenv('CLICKHOUSE_HOST', 'localhost')
        self.port = int(port or os.getenv('CLICKHOUSE_PORT', 8123))
        self.user = user or os.getenv('CLICKHOUSE_USER', 'admin')
        self.password = password or os.getenv('CLICKHOUSE_PASSWORD', 'admin123')
        self.database = database or os.getenv('CLICKHOUSE_DB', 'property_tax')
        self._client: Optional[Client] = None

    def connect(self) -> Client:
        """Establish connection to ClickHouse."""
        if self._client is None:
            self._client = clickhouse_connect.get_client(
                host=self.host,
                port=self.port,
                username=self.user,
                password=self.password,
                database=self.database
            )
            logger.info(f"Connected to ClickHouse at {self.host}:{self.port}")
        return self._client

    def close(self):
        """Close the connection."""
        if self._client:
            self._client.close()
            self._client = None

    def execute(self, query: str, parameters: Optional[Dict] = None) -> Any:
        """Execute a query."""
        client = self.connect()
        logger.debug(f"Executing query: {query[:200]}...")
        return client.command(query, parameters=parameters)

    def query(self, query: str, parameters: Optional[Dict] = None) -> List[Dict]:
        """Execute a query and return results as list of dicts."""
        client = self.connect()
        result = client.query(query, parameters=parameters)
        columns = result.column_names
        return [dict(zip(columns, row)) for row in result.result_rows]

    def batch_insert(
        self,
        table: str,
        rows: List[Dict[str, Any]],
        column_names: Optional[List[str]] = None
    ) -> int:
        """
        Batch insert rows into a table.

        Args:
            table: Target table name
            rows: List of dictionaries representing rows
            column_names: Optional list of column names (inferred from first row if not provided)

        Returns:
            Number of rows inserted
        """
        if not rows:
            logger.info(f"No rows to insert into {table}")
            return 0

        client = self.connect()

        if column_names is None:
            column_names = list(rows[0].keys())

        data = [[row.get(col) for col in column_names] for row in rows]

        client.insert(
            table=table,
            data=data,
            column_names=column_names
        )

        logger.info(f"Inserted {len(rows)} rows into {table}")
        return len(rows)

    def get_unprocessed_events(
        self,
        table: str,
        batch_size: int = 10000,
        min_time: Optional[datetime] = None,
        max_time: Optional[datetime] = None
    ) -> List[Dict]:
        """
        Fetch unprocessed events from raw event store.

        Args:
            table: Source table (property_event_raw or demand_event_raw)
            batch_size: Maximum number of events to fetch
            min_time: Optional minimum ingestion time filter
            max_time: Optional maximum ingestion time filter

        Returns:
            List of unprocessed events
        """
        conditions = ["processed = false"]
        params = {}

        if min_time:
            conditions.append("ingestion_time >= {min_time:DateTime64(3)}")
            params['min_time'] = min_time

        if max_time:
            conditions.append("ingestion_time < {max_time:DateTime64(3)}")
            params['max_time'] = max_time

        where_clause = " AND ".join(conditions)

        query = f"""
            SELECT event_id, message, ingestion_time
            FROM {table}
            WHERE {where_clause}
            ORDER BY ingestion_time
            LIMIT {batch_size}
        """

        return self.query(query, params)

    def mark_events_processed(
        self,
        table: str,
        event_ids: List[str],
        processing_time: datetime
    ):
        """
        Mark events as processed using ALTER TABLE UPDATE.
        Note: This uses lightweight mutations which are eventually consistent.

        For the pipeline's idempotency, we rely on the raw event store
        maintaining the processed flag.
        """
        if not event_ids:
            return

        event_ids_str = ", ".join([f"'{eid}'" for eid in event_ids])

        query = f"""
            ALTER TABLE {table}
            UPDATE
                processed = true,
                processing_time = toDateTime64('{processing_time.isoformat()}', 3)
            WHERE event_id IN ({event_ids_str})
        """

        self.execute(query)
        logger.info(f"Marked {len(event_ids)} events as processed in {table}")

    def get_existing_record(
        self,
        table: str,
        key_columns: List[str],
        key_values: Dict[str, Any]
    ) -> Optional[Dict]:
        """
        Get the current state of a record for generating -1 row.
        Uses sum(sign) to get the effective current state.

        Args:
            table: Target table
            key_columns: Primary key column names
            key_values: Primary key values

        Returns:
            Current state dict or None if not exists
        """
        conditions = []
        params = {}

        for i, col in enumerate(key_columns):
            param_name = f"key_{i}"
            conditions.append(f"{col} = {{{param_name}:String}}")
            params[param_name] = str(key_values.get(col, ''))

        where_clause = " AND ".join(conditions)

        # Get all columns except sign, then check if record exists
        query = f"""
            SELECT *
            FROM {table}
            WHERE {where_clause}
            GROUP BY {', '.join(key_columns)}
            HAVING sum(sign) > 0
            LIMIT 1
        """

        try:
            results = self.query(query, params)
            return results[0] if results else None
        except Exception as e:
            logger.warning(f"Error fetching existing record: {e}")
            return None

    def update_processing_state(
        self,
        entity_type: str,
        last_processed_time: datetime,
        last_processed_event_id: str,
        batch_id: str,
        records_processed: int
    ):
        """Update the processing state for tracking."""
        self.batch_insert(
            'processing_state',
            [{
                'entity_type': entity_type,
                'last_processed_time': last_processed_time,
                'last_processed_event_id': last_processed_event_id,
                'batch_id': batch_id,
                'records_processed': records_processed,
                'processing_time': datetime.now()
            }]
        )

    def get_last_processing_state(self, entity_type: str) -> Optional[Dict]:
        """Get the last processing state for an entity type."""
        query = """
            SELECT *
            FROM processing_state
            WHERE entity_type = {entity_type:String}
            ORDER BY processing_time DESC
            LIMIT 1
        """
        results = self.query(query, {'entity_type': entity_type})
        return results[0] if results else None

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
