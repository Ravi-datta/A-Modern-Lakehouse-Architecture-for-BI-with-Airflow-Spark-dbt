-- Initialize databases for Sales Lakehouse
-- This script runs when PostgreSQL container starts

-- Create Airflow database
CREATE DATABASE airflow;

-- Create Sales Warehouse database
CREATE DATABASE sales_warehouse;

-- Grant permissions to sales user
GRANT ALL PRIVILEGES ON DATABASE airflow TO sales;
GRANT ALL PRIVILEGES ON DATABASE sales_warehouse TO sales;

-- Connect to sales_warehouse and create schemas
\c sales_warehouse;

-- Create schemas for different data layers
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS mart;

-- Grant permissions on schemas
GRANT ALL PRIVILEGES ON SCHEMA raw TO sales;
GRANT ALL PRIVILEGES ON SCHEMA bronze TO sales;
GRANT ALL PRIVILEGES ON SCHEMA silver TO sales;
GRANT ALL PRIVILEGES ON SCHEMA gold TO sales;
GRANT ALL PRIVILEGES ON SCHEMA mart TO sales;

-- Create extension for UUID generation
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Create extension for JSON operations
CREATE EXTENSION IF NOT EXISTS "pg_stat_statements";

-- Set default search path
ALTER DATABASE sales_warehouse SET search_path TO gold, silver, bronze, raw, public;
