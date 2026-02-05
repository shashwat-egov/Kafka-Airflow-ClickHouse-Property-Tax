# Property Tax Pipeline Makefile

.PHONY: help up down logs migrate topics test-data verify clean

# Default target
help:
	@echo "Property Tax Analytics Pipeline"
	@echo "================================"
	@echo ""
	@echo "Usage: make <target>"
	@echo ""
	@echo "Targets:"
	@echo "  up          Start all services (docker-compose up -d)"
	@echo "  down        Stop all services (docker-compose down)"
	@echo "  logs        View logs (docker-compose logs -f)"
	@echo "  migrate     Run database migrations"
	@echo "  topics      Create Kafka topics"
	@echo "  test-data   Generate test data (10K properties, 70K demands)"
	@echo "  verify      Run verification checks"
	@echo "  clean       Stop services and remove volumes"
	@echo "  shell-ch    Open ClickHouse client shell"
	@echo "  shell-kafka Open Kafka shell"
	@echo ""
	@echo "Quick start:"
	@echo "  make up && make migrate && make topics && make test-data"

# Start all services
up:
	@echo "Starting services..."
	docker-compose up -d
	@echo "Waiting for services to be ready..."
	@sleep 10
	@echo "Services started. Access points:"
	@echo "  - Airflow UI: http://localhost:8080 (admin/admin)"
	@echo "  - ClickHouse: http://localhost:8123"
	@echo "  - Kafka: localhost:9092"

# Stop all services
down:
	@echo "Stopping services..."
	docker-compose down

# View logs
logs:
	docker-compose logs -f

# View specific service logs
logs-ch:
	docker-compose logs -f clickhouse

logs-airflow:
	docker-compose logs -f airflow-scheduler airflow-webserver

logs-kafka:
	docker-compose logs -f kafka

# Run database migrations
migrate:
	@echo "Running migrations..."
	pip install -q clickhouse-connect
	python scripts/run_migrations_http.py

# Create Kafka topics
topics:
	@echo "Creating Kafka topics..."
	./scripts/setup_kafka_topics.sh

# Generate test data
test-data:
	@echo "Generating test data..."
	pip install -q clickhouse-connect
	python scripts/generate_test_data.py --properties 10000 --demands 70000 --output clickhouse

# Generate smaller test data set
test-data-small:
	@echo "Generating small test data set..."
	pip install -q clickhouse-connect
	python scripts/generate_test_data.py --properties 1000 --demands 7000 --output clickhouse

# Run verification
verify:
	@echo "Running verification..."
	pip install -q clickhouse-connect
	python scripts/verify_data.py --verbose

# Clean up (stop services and remove volumes)
clean:
	@echo "Cleaning up..."
	docker-compose down -v
	@echo "Cleanup complete."

# Open ClickHouse client shell
shell-ch:
	docker exec -it clickhouse clickhouse-client --user admin --password admin123 --database property_tax

# Open Kafka shell
shell-kafka:
	docker exec -it kafka bash

# Quick ClickHouse query
query:
	@read -p "Enter query: " q; \
	docker exec clickhouse clickhouse-client --user admin --password admin123 --database property_tax -q "$$q"

# Check service health
health:
	@echo "Service Health:"
	@echo "---------------"
	@docker-compose ps
	@echo ""
	@echo "ClickHouse:"
	@curl -s http://localhost:8123/ping && echo " - OK" || echo " - FAILED"
	@echo ""
	@echo "Airflow:"
	@curl -s http://localhost:8080/health | head -c 100 || echo "FAILED"
	@echo ""

# Full setup (for first time)
setup: up
	@echo "Waiting for ClickHouse to be ready..."
	@sleep 15
	$(MAKE) migrate
	$(MAKE) topics
	@echo ""
	@echo "Setup complete! Next steps:"
	@echo "  1. Generate test data: make test-data"
	@echo "  2. Enable DAG in Airflow UI: http://localhost:8080"
	@echo "  3. Trigger DAG run"
	@echo "  4. Verify data: make verify"
