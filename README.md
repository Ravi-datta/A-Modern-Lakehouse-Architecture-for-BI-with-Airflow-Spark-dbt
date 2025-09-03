# Sales Lakehouse Data Platform

A comprehensive batch + streaming data platform for sales analytics with orchestration, data quality, and BI capabilities.

## Architecture

```mermaid
graph TB
    subgraph "Data Sources"
        CSV[CSV Dumps<br/>Web Sales]
        MySQL[MySQL Export<br/>Store Sales]
        API[REST API<br/>Marketing Spend]
        KAFKA[Kafka Topic<br/>web_sales_events]
    end
    
    subgraph "Ingestion Layer"
        BATCH[Batch Ingestion<br/>Apache Spark]
        STREAM[Streaming Ingestion<br/>Spark Structured Streaming]
    end
    
    subgraph "Storage Layer"
        BRONZE[Bronze Layer<br/>Parquet/Delta]
        SILVER[Silver Layer<br/>Parquet]
        WAREHOUSE[Data Warehouse<br/>PostgreSQL]
    end
    
    subgraph "Processing Layer"
        SPARK[Apache Spark<br/>Batch + Streaming]
        DBT[dbt<br/>Transformations]
    end
    
    subgraph "Orchestration"
        AIRFLOW[Apache Airflow<br/>DAGs]
    end
    
    subgraph "Quality & Monitoring"
        GE[Great Expectations<br/>Data Quality]
        CATALOG[Data Catalog<br/>YAML Metadata]
    end
    
    subgraph "BI & Analytics"
        NOTEBOOKS[Jupyter Notebooks<br/>Matplotlib Charts]
        DASHBOARDS[BI Dashboards]
    end
    
    CSV --> BATCH
    MySQL --> BATCH
    API --> BATCH
    KAFKA --> STREAM
    
    BATCH --> BRONZE
    STREAM --> BRONZE
    
    BRONZE --> SILVER
    SILVER --> WAREHOUSE
    
    AIRFLOW --> BATCH
    AIRFLOW --> STREAM
    AIRFLOW --> DBT
    
    SILVER --> GE
    WAREHOUSE --> GE
    
    WAREHOUSE --> NOTEBOOKS
    WAREHOUSE --> DASHBOARDS
```

## Quick Start

```bash
# Start all services
make up

# Bootstrap with sample data
make bootstrap

# View Airflow UI
open http://localhost:8080

# View MinIO UI
open http://localhost:9001

# View Jupyter Notebooks
open http://localhost:8888
```

## Project Structure

```
sales-lakehouse/
├── airflow/                 # Airflow DAGs and configuration
├── spark/                   # Spark jobs (batch and streaming)
├── dbt/                     # dbt models and transformations
├── infra/                   # Docker infrastructure
├── quality/                 # Great Expectations suites
├── notebooks/               # BI notebooks and charts
├── data/                    # Sample data files
├── docs/                    # Documentation and data dictionary
├── tests/                   # Unit and integration tests
├── Makefile                 # Build and deployment commands
└── .github/workflows/       # CI/CD pipelines
```

## Data Flow

### Batch Processing
1. **Ingestion**: CSV, MySQL, and API data ingested daily
2. **Bronze Layer**: Raw data stored as Parquet with partitioning
3. **Silver Layer**: Cleaned and standardized data
4. **Warehouse**: Loaded into PostgreSQL via JDBC
5. **Quality**: Great Expectations validation post-load

### Streaming Processing
1. **Real-time**: Kafka events consumed continuously
2. **Bronze**: Events stored in Delta format
3. **Aggregation**: Mini-batch aggregations
4. **Warehouse**: Incremental upserts to fact tables

## Data Dictionary

### Fact Tables
- **FactSales**: Core sales transactions with product, channel, and date dimensions
- **FactMarketingSpend**: Marketing campaign spend by channel and date

### Dimension Tables
- **DimProduct**: Product catalog with categories and attributes
- **DimChannel**: Sales channels (web, store, mobile)
- **DimDate**: Date dimension with fiscal periods
- **DimCustomer**: Customer demographics and segments

## Performance

- **Batch Processing**: 10M+ rows processed locally
- **Streaming**: Sub-second latency for real-time events
- **Partitioning**: By `ingest_date` for optimal query performance
- **Indexing**: Strategic indexes on warehouse tables

## Monitoring

- **Data Quality**: Automated validation with Great Expectations
- **Pipeline Health**: Airflow monitoring and alerting
- **Performance**: Processing time and throughput metrics
- **Data Lineage**: End-to-end data flow tracking

## Development

```bash
# Run tests
make test

# Format code
make format

# Lint code
make lint

# Generate documentation
make docs
```

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

## License

MIT License - see LICENSE file for details
