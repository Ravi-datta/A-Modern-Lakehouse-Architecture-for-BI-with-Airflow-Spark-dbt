.PHONY: help up down bootstrap clean test format lint docs logs spark-shell jupyter

# Default target
help:
	@echo "Sales Lakehouse Data Platform"
	@echo "============================="
	@echo ""
	@echo "Available commands:"
	@echo "  up          - Start all services (Airflow, Spark, MinIO, Kafka, PostgreSQL)"
	@echo "  down        - Stop all services"
	@echo "  bootstrap   - Initialize with sample data and run first pipeline"
	@echo "  clean       - Remove all containers, volumes, and data"
	@echo "  test        - Run all tests (unit, integration, dbt)"
	@echo "  format      - Format Python and SQL code"
	@echo "  lint        - Lint Python and SQL code"
	@echo "  docs        - Generate documentation"
	@echo "  logs        - Show logs from all services"
	@echo "  spark-shell - Start Spark shell for interactive development"
	@echo "  jupyter     - Start Jupyter notebook server"
	@echo "  airflow     - Start only Airflow services"
	@echo "  data-quality - Run Great Expectations data quality checks"
	@echo "  reset       - Reset everything and start fresh"

# Start all services
up:
	@echo "Starting Sales Lakehouse services..."
	docker-compose -f infra/docker-compose.yml up -d
	@echo "Services started! Access points:"
	@echo "  Airflow UI: http://localhost:8080 (admin/admin)"
	@echo "  MinIO UI: http://localhost:9001 (minioadmin/minioadmin)"
	@echo "  Jupyter: http://localhost:8888"
	@echo "  PostgreSQL: localhost:5432 (sales/sales123)"

# Stop all services
down:
	@echo "Stopping Sales Lakehouse services..."
	docker-compose -f infra/docker-compose.yml down

# Bootstrap with sample data
bootstrap: up
	@echo "Bootstrapping Sales Lakehouse with sample data..."
	@echo "Waiting for services to be ready..."
	sleep 30
	@echo "Creating sample data..."
	python scripts/generate_sample_data.py
	@echo "Running initial pipeline..."
	docker exec sales-lakehouse-airflow-webserver-1 airflow dags trigger ingest_batch
	@echo "Bootstrap complete! Check Airflow UI for pipeline status."

# Clean everything
clean:
	@echo "Cleaning up Sales Lakehouse..."
	docker-compose -f infra/docker-compose.yml down -v
	docker system prune -f
	rm -rf data/processed/*
	rm -rf logs/*
	@echo "Cleanup complete!"

# Run tests
test:
	@echo "Running tests..."
	python -m pytest tests/ -v
	@echo "Running dbt tests..."
	cd dbt && dbt test
	@echo "Running Great Expectations..."
	python quality/run_expectations.py
	@echo "Tests complete!"

# Format code
format:
	@echo "Formatting Python code..."
	black spark/ tests/ scripts/ quality/
	isort spark/ tests/ scripts/ quality/
	@echo "Formatting SQL code..."
	cd dbt && dbt run-operation format_sql
	@echo "Code formatting complete!"

# Lint code
lint:
	@echo "Linting Python code..."
	flake8 spark/ tests/ scripts/ quality/
	mypy spark/ tests/ scripts/ quality/
	@echo "Linting SQL code..."
	cd dbt && dbt run-operation lint_sql
	@echo "Linting complete!"

# Generate documentation
docs:
	@echo "Generating documentation..."
	cd dbt && dbt docs generate
	@echo "Documentation generated at dbt/target/index.html"

# Show logs
logs:
	docker-compose -f infra/docker-compose.yml logs -f

# Start Spark shell
spark-shell:
	@echo "Starting Spark shell..."
	docker exec -it sales-lakehouse-spark-master-1 spark-shell

# Start Jupyter
jupyter:
	@echo "Starting Jupyter notebook server..."
	docker-compose -f infra/docker-compose.yml up -d jupyter
	@echo "Jupyter available at http://localhost:8888"

# Start only Airflow
airflow:
	@echo "Starting Airflow services..."
	docker-compose -f infra/docker-compose.yml up -d airflow-webserver airflow-scheduler airflow-worker
	@echo "Airflow UI available at http://localhost:8080"

# Run data quality checks
data-quality:
	@echo "Running Great Expectations data quality checks..."
	python quality/run_expectations.py

# Reset everything
reset: clean bootstrap

# Development helpers
dev-setup:
	@echo "Setting up development environment..."
	pip install -r requirements-dev.txt
	pre-commit install
	@echo "Development setup complete!"

# Performance testing
perf-test:
	@echo "Running performance tests..."
	python tests/performance/test_10m_rows.py
	@echo "Performance test complete!"

# Security scan
security-scan:
	@echo "Running security scan..."
	safety check
	bandit -r spark/ tests/ scripts/
	@echo "Security scan complete!"

# Backup data
backup:
	@echo "Creating backup..."
	tar -czf backup_$(date +%Y%m%d_%H%M%S).tar.gz data/ dbt/target/ logs/
	@echo "Backup created!"

# Restore data
restore:
	@echo "Restoring from backup..."
	tar -xzf $(BACKUP_FILE)
	@echo "Restore complete!"
