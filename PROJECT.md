# Property Tax Analytics Pipeline

A CollapsingMergeTree-based analytical pipeline for Property Tax data using ClickHouse, with Airflow-based orchestration for transformation and mart refresh.

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Data Flow](#data-flow)
- [Design Principles](#design-principles)
- [Entity Design](#entity-design)
- [Layer Architecture](#layer-architecture)
- [Mutation Strategy](#mutation-strategy)
- [Setup Instructions](#setup-instructions)
- [Running the Pipeline](#running-the-pipeline)
- [Verification](#verification)
- [Troubleshooting](#troubleshooting)

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          Property Tax Analytics Pipeline                      │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                               │
│  ┌─────────┐    ┌──────────────────┐    ┌─────────────────────────────────┐ │
│  │  Kafka  │───▶│  ClickHouse Raw  │───▶│     Airflow Transformation      │ │
│  │ Topics  │    │  (JSONAsString)  │    │  (Parse, Flatten, +1/-1 Rows)   │ │
│  └─────────┘    └──────────────────┘    └───────────────┬─────────────────┘ │
│                                                          │                    │
│                                                          ▼                    │
│                 ┌──────────────────────────────────────────────────────────┐ │
│                 │            CollapsingMergeTree Entity Tables              │ │
│                 │  property_ch │ unit_ch │ owner_ch │ demand_ch │ ...      │ │
│                 └───────────────────────────┬──────────────────────────────┘ │
│                                             │                                 │
│                                             ▼                                 │
│                 ┌──────────────────────────────────────────────────────────┐ │
│                 │                  Mart Tables                              │ │
│                 │  (Pre-aggregated with sum(sign) semantics)               │ │
│                 └──────────────────────────────────────────────────────────┘ │
│                                                                               │
└─────────────────────────────────────────────────────────────────────────────┘
```

## Data Flow

```
Kafka → ClickHouse Raw (JSON String) → Airflow Transformation → CollapsingMergeTree Tables → Airflow Mart Queries
```

### Non-Negotiable Constraints

| Constraint | Rationale |
|------------|-----------|
| No UPDATE or DELETE statements | Immutable audit trail |
| No ReplacingMergeTree | Explicit control over state changes |
| No FINAL clause in mart queries | Predictable performance |
| JSON parsing NOT in analytical queries | Clean analytical layer |
| No ClickHouse Refreshable MVs | Airflow handles orchestration |

## Design Principles

| Pattern | Purpose |
|---------|---------|
| CollapsingMergeTree | Deterministic state replacement |
| +1 / -1 mutation model | Immutable audit trail with logical updates |
| Airflow-controlled refresh | Explicit orchestration and visibility |
| JSON parsing outside ClickHouse | Clean analytical layer |
| No FINAL | Predictable performance |
| sum(sign) semantics | Efficient latest-state evaluation |

## Entity Design

### Primary Keys

| Entity | Primary Key (ORDER BY) |
|--------|------------------------|
| Property | (tenant_id, property_id) |
| Unit | (tenant_id, property_id, unit_id) |
| Owner | (tenant_id, property_id, owner_uuid) |
| Address | (tenant_id, property_id) |
| Demand | (tenant_id, demand_id) |
| DemandDetail | (tenant_id, demand_id, tax_head_code) |

### Required Columns

Each entity table includes:
- `sign Int8` - Collapsing sign (+1 or -1)
- `created_time DateTime64(3)` - Record creation timestamp
- `last_modified_time DateTime64(3)` - Last modification timestamp
- `version UInt64` - Version for optimistic locking

### Partitioning

All tables partitioned by: `toYYYYMM(last_modified_time)`

## Layer Architecture

### Layer 1: Kafka Tables

```sql
-- kafka_property_events
-- kafka_demand_events
ENGINE = Kafka()
-- Format: JSONAsString (no parsing)
```

### Layer 2: Raw Event Store

```sql
-- property_event_raw
-- demand_event_raw
ENGINE = MergeTree()
-- Append-only, stores raw JSON + ingestion timestamp
```

### Layer 3: CollapsingMergeTree Tables

```sql
-- property_ch, unit_ch, owner_ch, address_ch, demand_ch, demand_detail_ch
ENGINE = CollapsingMergeTree(sign)
ORDER BY (dedup key columns)
PARTITION BY toYYYYMM(last_modified_time)
```

### Layer 4: Mart Tables

Pre-aggregated analytical tables:
- `mart_property_counts_by_category`
- `mart_new_properties_by_fy`
- `mart_demand_by_tax_head`
- `mart_collections_by_month`
- `mart_defaulters`
- `mart_property_by_locality`
- `mart_revenue_dashboard`
- `mart_owner_analytics`

## Mutation Strategy

### Operation Classification

```python
if created_time == last_modified_time:
    # INSERT: Single row with sign = +1
    insert_row(data, sign=+1)
else:
    # UPDATE: Two rows
    insert_row(previous_state, sign=-1)  # Cancel previous
    insert_row(new_state, sign=+1)       # Add new state
```

### Collapsing Logic

The CollapsingMergeTree engine uses the `sign` column to collapse rows:
- `sign = +1`: Active row
- `sign = -1`: Cancellation row

For any primary key, the effective state is:
```sql
SELECT * FROM table WHERE primary_key = X GROUP BY primary_key HAVING sum(sign) > 0
```

### Example: Property Update

1. **Initial Insert** (created_time = 2024-01-01 10:00:00):
   ```
   | tenant_id | property_id | status | sign |
   |-----------|-------------|--------|------|
   | pb.amritsar | PT-001 | ACTIVE | +1 |
   ```

2. **Status Update** (last_modified_time = 2024-01-15 14:00:00):
   ```
   | tenant_id | property_id | status | sign |
   |-----------|-------------|--------|------|
   | pb.amritsar | PT-001 | ACTIVE | +1 |   <-- Original
   | pb.amritsar | PT-001 | ACTIVE | -1 |   <-- Cancel
   | pb.amritsar | PT-001 | INACTIVE | +1 | <-- New state
   ```

3. **Effective State** (sum(sign) = 1):
   ```
   | tenant_id | property_id | status |
   |-----------|-------------|--------|
   | pb.amritsar | PT-001 | INACTIVE |
   ```

## Setup Instructions

### Prerequisites

- Docker and Docker Compose
- Python 3.9+
- pip

### 1. Start Infrastructure

```bash
# Start all services
docker-compose up -d

# Verify services are running
docker-compose ps
```

Services:
- **Zookeeper**: localhost:2181
- **Kafka**: localhost:9092
- **ClickHouse**: localhost:8123 (HTTP), localhost:9000 (Native)
- **Airflow**: localhost:8080
- **PostgreSQL** (Airflow metadata): localhost:5432
- **Redis** (Airflow Celery): localhost:6379

### 2. Create Kafka Topics

```bash
./scripts/setup_kafka_topics.sh
```

### 3. Run Database Migrations

```bash
# Using Python (recommended)
pip install clickhouse-connect
python scripts/run_migrations_http.py

# Or using clickhouse-client
./scripts/run_migrations.sh
```

### 4. Install Python Dependencies

```bash
pip install -r requirements.txt
```

### 5. Generate Test Data

```bash
# Generate 10K properties and 70K demands
python scripts/generate_test_data.py \
    --properties 10000 \
    --demands 70000 \
    --output clickhouse

# Options:
#   --output clickhouse  # Direct to ClickHouse raw tables
#   --output kafka       # To Kafka topics
#   --output file        # To JSON files
```

## Running the Pipeline

### Manual Execution

1. **Access Airflow UI**: http://localhost:8080
   - Username: admin
   - Password: admin

2. **Enable the DAG**: Toggle `property_tax_pipeline` to ON

3. **Trigger a run**: Click "Trigger DAG"

### DAG Structure

```
start
  ├── process_property_events ─┬── entities_complete
  └── process_demand_events   ─┘
                                       │
                                       ▼
       ┌───────────────────────────────┴───────────────────────────────┐
       │                                                               │
       ▼                                                               ▼
refresh_mart_property_counts                               refresh_mart_defaulters
refresh_mart_new_properties_by_fy                         refresh_mart_property_by_locality
refresh_mart_demand_by_tax_head                           refresh_mart_revenue_dashboard
refresh_mart_collections_by_month                         refresh_mart_owner_analytics
       │                                                               │
       └───────────────────────────────┬───────────────────────────────┘
                                       ▼
                                      end
```

### DAG Features

- **Idempotent**: Safe to re-run
- **Deterministic windowing**: Processes data by logical date
- **Batch processing**: All inserts are batched
- **State tracking**: Maintains processing state for recovery

## Verification

### Run Verification Script

```bash
python scripts/verify_data.py --verbose
```

### Verification Checks

1. **Collapsing verification**: sum(sign) = 1 for all primary keys
2. **No duplicates**: No primary keys with sum(sign) > 1
3. **Update pairs**: Proper +1/-1 pairs for updates
4. **Mart accuracy**: Mart counts match source data
5. **Processing state**: All raw events marked as processed
6. **Data quality**: No orphaned records or invalid amounts

### Manual Verification Queries

```sql
-- Verify property collapsing
SELECT
    count(*) AS total_pk,
    countIf(sign_sum = 1) AS valid,
    countIf(sign_sum != 1) AS invalid
FROM (
    SELECT tenant_id, property_id, sum(sign) AS sign_sum
    FROM property_ch
    GROUP BY tenant_id, property_id
);

-- Check effective property count
SELECT sum(sign) AS property_count FROM property_ch;

-- Verify no duplicate live rows
SELECT tenant_id, property_id, sum(sign)
FROM property_ch
GROUP BY tenant_id, property_id
HAVING sum(sign) > 1;
```

## Querying Data

### Important: Always Use sum(sign) Semantics

```sql
-- CORRECT: Get active properties
SELECT tenant_id, property_id, status
FROM property_ch
GROUP BY tenant_id, property_id, status
HAVING sum(sign) > 0;

-- CORRECT: Aggregate with sign
SELECT
    tenant_id,
    sum(land_area * sign) AS total_land_area
FROM property_ch
GROUP BY tenant_id
HAVING sum(sign) > 0;

-- WRONG: Don't use FINAL
SELECT * FROM property_ch FINAL;  -- AVOID THIS

-- WRONG: Don't query without sum(sign)
SELECT * FROM property_ch WHERE sign = 1;  -- May include cancelled rows
```

### Sample Analytical Queries

```sql
-- Property count by tenant and status
SELECT
    tenant_id,
    status,
    toUInt64(sum(sign)) AS property_count
FROM property_ch
GROUP BY tenant_id, status
HAVING sum(sign) > 0
ORDER BY tenant_id, property_count DESC;

-- Total demand by financial year
SELECT
    financial_year,
    sum(tax_amount * sign) AS total_demand,
    sum(collection_amount * sign) AS total_collected
FROM demand_detail_ch
GROUP BY financial_year
HAVING sum(sign) > 0
ORDER BY financial_year;

-- Top defaulters
SELECT
    p.tenant_id,
    p.property_id,
    o.name AS owner_name,
    sum(dd.tax_amount * dd.sign) AS demand_amount,
    sum(dd.collection_amount * dd.sign) AS paid_amount,
    sum((dd.tax_amount - dd.collection_amount) * dd.sign) AS pending_amount
FROM property_ch p
INNER JOIN owner_ch o ON p.tenant_id = o.tenant_id AND p.property_id = o.property_id
INNER JOIN demand_ch d ON p.tenant_id = d.tenant_id AND p.property_id = d.property_id
INNER JOIN demand_detail_ch dd ON d.tenant_id = dd.tenant_id AND d.demand_id = dd.demand_id
WHERE o.is_primary_owner = true
GROUP BY p.tenant_id, p.property_id, o.name
HAVING sum(p.sign) > 0 AND sum((dd.tax_amount - dd.collection_amount) * dd.sign) > 0
ORDER BY pending_amount DESC
LIMIT 100;
```

## Troubleshooting

### Common Issues

#### 1. ClickHouse Connection Failed

```bash
# Check ClickHouse is running
docker-compose ps clickhouse

# Check logs
docker-compose logs clickhouse

# Test connection
curl http://localhost:8123/ping
```

#### 2. Kafka Topics Not Created

```bash
# Recreate topics
docker exec kafka kafka-topics --create \
    --bootstrap-server localhost:9092 \
    --topic property-events \
    --partitions 4 \
    --replication-factor 1 \
    --if-not-exists
```

#### 3. Airflow DAG Not Visible

```bash
# Check scheduler logs
docker-compose logs airflow-scheduler

# Verify DAG file is valid
docker exec airflow_scheduler python -c "from airflow.models import DagBag; db = DagBag('/opt/airflow/dags'); print(db.import_errors)"
```

#### 4. Verification Failures

```sql
-- Check for orphaned cancellation rows
SELECT tenant_id, property_id, sum(sign)
FROM property_ch
GROUP BY tenant_id, property_id
HAVING sum(sign) < 1;

-- Force merge to collapse rows
OPTIMIZE TABLE property_ch FINAL;
```

### Log Locations

- ClickHouse: `docker-compose logs clickhouse`
- Airflow: `docker-compose logs airflow-scheduler`
- Kafka: `docker-compose logs kafka`

## Project Structure

```
pt-ch-experiment/
├── docker-compose.yml          # Infrastructure setup
├── PROJECT.md                  # This documentation
├── requirements.txt            # Python dependencies
├── config/
│   └── clickhouse/
│       └── users.xml           # ClickHouse user configuration
├── migrations/
│   ├── 001_create_database.sql
│   ├── 002_kafka_tables.sql
│   ├── 003_raw_event_store.sql
│   ├── 004_collapsing_tables.sql
│   └── 005_mart_tables.sql
├── airflow/
│   ├── dags/
│   │   └── property_tax_pipeline.py
│   └── plugins/
│       └── transformers/
│           ├── __init__.py
│           ├── clickhouse_client.py
│           ├── property_transformer.py
│           └── demand_transformer.py
├── scripts/
│   ├── generate_test_data.py   # Test data generator
│   ├── verify_data.py          # Verification script
│   ├── run_migrations.sh       # Bash migration runner
│   ├── run_migrations_http.py  # Python migration runner
│   └── setup_kafka_topics.sh   # Kafka topic setup
└── verification/
    └── verify_collapsing.sql   # Verification queries
```

## Maintenance

### Optimizing Tables

```sql
-- Force merge to collapse old partitions
OPTIMIZE TABLE property_ch FINAL;
OPTIMIZE TABLE demand_ch FINAL;
```

### Monitoring

```sql
-- Check table sizes
SELECT
    table,
    formatReadableSize(sum(bytes_on_disk)) AS size,
    sum(rows) AS rows
FROM system.parts
WHERE database = 'property_tax'
GROUP BY table
ORDER BY sum(bytes_on_disk) DESC;

-- Check partition distribution
SELECT
    table,
    partition,
    sum(rows) AS rows
FROM system.parts
WHERE database = 'property_tax' AND active
GROUP BY table, partition
ORDER BY table, partition;
```

### Backfilling

To reprocess data:

1. Mark events as unprocessed:
```sql
ALTER TABLE property_event_raw
UPDATE processed = false
WHERE ingestion_time >= '2024-01-01' AND ingestion_time < '2024-02-01';
```

2. Trigger Airflow DAG for the date range.

## License

Internal use only.
