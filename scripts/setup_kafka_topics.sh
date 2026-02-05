#!/bin/bash
# Create Kafka topics for Property Tax pipeline

set -e

KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"

echo "=============================================="
echo "Creating Kafka Topics"
echo "=============================================="
echo "Bootstrap Server: $KAFKA_BOOTSTRAP"
echo "=============================================="

# Create property-events topic
echo "Creating topic: property-events"
docker exec kafka kafka-topics --create \
    --bootstrap-server localhost:9092 \
    --topic property-events \
    --partitions 4 \
    --replication-factor 1 \
    --if-not-exists

# Create demand-events topic
echo "Creating topic: demand-events"
docker exec kafka kafka-topics --create \
    --bootstrap-server localhost:9092 \
    --topic demand-events \
    --partitions 4 \
    --replication-factor 1 \
    --if-not-exists

# List topics
echo ""
echo "Created topics:"
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

echo ""
echo "=============================================="
echo "Kafka topics created successfully!"
echo "=============================================="
