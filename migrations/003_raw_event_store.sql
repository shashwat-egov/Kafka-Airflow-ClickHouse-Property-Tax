-- Migration 003: Raw Event Store Tables
-- Purpose: Layer 2 - Append-only raw event storage with ingestion timestamp
-- Engine: MergeTree (append-only, no collapsing)

-- Property Events Raw Store
CREATE TABLE IF NOT EXISTS property_tax.property_event_raw
(
    event_id UUID DEFAULT generateUUIDv4(),
    message String,
    ingestion_time DateTime64(3) DEFAULT now64(3),
    kafka_offset UInt64 DEFAULT 0,
    kafka_partition UInt32 DEFAULT 0,
    processed Bool DEFAULT false,
    processing_time DateTime64(3) DEFAULT toDateTime64('1970-01-01 00:00:00', 3)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(ingestion_time)
ORDER BY (ingestion_time, event_id)
SETTINGS index_granularity = 8192;

-- Demand Events Raw Store
CREATE TABLE IF NOT EXISTS property_tax.demand_event_raw
(
    event_id UUID DEFAULT generateUUIDv4(),
    message String,
    ingestion_time DateTime64(3) DEFAULT now64(3),
    kafka_offset UInt64 DEFAULT 0,
    kafka_partition UInt32 DEFAULT 0,
    processed Bool DEFAULT false,
    processing_time DateTime64(3) DEFAULT toDateTime64('1970-01-01 00:00:00', 3)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(ingestion_time)
ORDER BY (ingestion_time, event_id)
SETTINGS index_granularity = 8192;

-- Materialized View: Kafka to Property Raw Store
CREATE MATERIALIZED VIEW IF NOT EXISTS property_tax.mv_kafka_to_property_raw
TO property_tax.property_event_raw
AS SELECT
    generateUUIDv4() AS event_id,
    message,
    now64(3) AS ingestion_time,
    _offset AS kafka_offset,
    _partition AS kafka_partition,
    false AS processed,
    toDateTime64('1970-01-01 00:00:00', 3) AS processing_time
FROM property_tax.kafka_property_events;

-- Materialized View: Kafka to Demand Raw Store
CREATE MATERIALIZED VIEW IF NOT EXISTS property_tax.mv_kafka_to_demand_raw
TO property_tax.demand_event_raw
AS SELECT
    generateUUIDv4() AS event_id,
    message,
    now64(3) AS ingestion_time,
    _offset AS kafka_offset,
    _partition AS kafka_partition,
    false AS processed,
    toDateTime64('1970-01-01 00:00:00', 3) AS processing_time
FROM property_tax.kafka_demand_events;
