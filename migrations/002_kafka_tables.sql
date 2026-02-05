-- Migration 002: Kafka Engine Tables
-- Purpose: Layer 1 - Kafka consumer tables for raw JSON events
-- Format: JSONAsString (no parsing at this layer)

-- Property Events Kafka Table
CREATE TABLE IF NOT EXISTS property_tax.kafka_property_events
(
    message String
)
ENGINE = Kafka()
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'property-events',
    kafka_group_name = 'clickhouse-property-consumer',
    kafka_format = 'JSONAsString',
    kafka_num_consumers = 1,
    kafka_max_block_size = 1048576;

-- Demand Events Kafka Table
CREATE TABLE IF NOT EXISTS property_tax.kafka_demand_events
(
    message String
)
ENGINE = Kafka()
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'demand-events',
    kafka_group_name = 'clickhouse-demand-consumer',
    kafka_format = 'JSONAsString',
    kafka_num_consumers = 1,
    kafka_max_block_size = 1048576;
