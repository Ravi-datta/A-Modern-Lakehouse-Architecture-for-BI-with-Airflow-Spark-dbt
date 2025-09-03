# Sales Lakehouse Data Dictionary

## Overview
This document provides a comprehensive overview of the data models, schemas, and business logic implemented in the Sales Lakehouse platform.

## Data Architecture

### Data Layers
1. **Bronze Layer**: Raw data ingestion with minimal transformation
2. **Silver Layer**: Cleaned and standardized data
3. **Gold Layer**: Business-ready data warehouse tables
4. **Mart Layer**: Aggregated business intelligence tables

## Fact Tables

### fact_sales
Core sales transaction table containing all sales events.

| Column | Data Type | Description | Business Rules |
|--------|-----------|-------------|----------------|
| sale_id | UUID | Unique identifier for each sale | Primary key, auto-generated |
| customer_id | UUID | Reference to customer dimension | Foreign key to dim_customer |
| product_id | UUID | Reference to product dimension | Foreign key to dim_product |
| sale_amount | DECIMAL(10,2) | Transaction amount in USD | Must be > 0 |
| sale_date | DATE | Date of sale | Derived from sale_timestamp |
| channel | VARCHAR(20) | Sales channel (web, store, mobile) | Must be in valid channel list |
| sale_year | INTEGER | Year of sale | Derived from sale_date |
| sale_month | INTEGER | Month of sale (1-12) | Derived from sale_date |
| sale_day | INTEGER | Day of sale (1-31) | Derived from sale_date |
| sale_day_of_week | INTEGER | Day of week (0-6, Sunday=0) | Derived from sale_date |
| sale_day_type | VARCHAR(10) | Weekday or weekend | Derived from sale_day_of_week |
| sale_season | VARCHAR(10) | Season (winter, spring, summer, fall) | Derived from sale_month |
| processed_at | TIMESTAMP | ETL processing timestamp | Auto-generated |

**Indexes:**
- Primary key on sale_id
- Index on sale_date
- Index on customer_id
- Index on product_id
- Index on channel

### fact_marketing_spend
Marketing campaign spend tracking.

| Column | Data Type | Description | Business Rules |
|--------|-----------|-------------|----------------|
| spend_id | UUID | Unique identifier for spend record | Primary key |
| campaign_id | UUID | Campaign identifier | Foreign key to dim_campaign |
| channel | VARCHAR(50) | Marketing channel | Must be valid channel |
| spend_date | DATE | Date of spend | Must be valid date |
| spend_amount | DECIMAL(10,2) | Amount spent in USD | Must be >= 0 |
| impressions | INTEGER | Number of impressions | Must be >= 0 |
| clicks | INTEGER | Number of clicks | Must be <= impressions |
| conversions | INTEGER | Number of conversions | Must be <= clicks |
| processed_at | TIMESTAMP | ETL processing timestamp | Auto-generated |

## Dimension Tables

### dim_product
Product catalog and attributes.

| Column | Data Type | Description | Business Rules |
|--------|-----------|-------------|----------------|
| product_id | UUID | Unique product identifier | Primary key |
| product_name | VARCHAR(255) | Product name | Must not be null |
| category | VARCHAR(100) | Product category | Must be valid category |
| price | DECIMAL(10,2) | Product price in USD | Must be >= 0 |
| is_active | BOOLEAN | Product availability status | True/False |
| price_tier | VARCHAR(20) | Price tier classification | budget, mid-range, premium |
| category_group | VARCHAR(50) | High-level category grouping | technology, apparel, entertainment, other |
| processed_at | TIMESTAMP | ETL processing timestamp | Auto-generated |

**Price Tier Logic:**
- budget: price < $50
- mid-range: $50 <= price < $200
- premium: price >= $200

**Category Group Logic:**
- technology: electronics, computers
- apparel: clothing, shoes
- entertainment: books, media
- other: all other categories

### dim_customer
Customer information and segmentation.

| Column | Data Type | Description | Business Rules |
|--------|-----------|-------------|----------------|
| customer_id | UUID | Unique customer identifier | Primary key |
| email | VARCHAR(255) | Customer email address | Must be valid email format |
| first_name | VARCHAR(100) | Customer first name | Title case |
| last_name | VARCHAR(100) | Customer last name | Title case |
| segment | VARCHAR(20) | Customer segment | premium, regular, basic |
| segment_rank | INTEGER | Segment ranking (1=premium, 2=regular, 3=basic) | Derived from segment |
| email_provider | VARCHAR(50) | Email service provider | gmail, yahoo, outlook, other |
| processed_at | TIMESTAMP | ETL processing timestamp | Auto-generated |

**Segment Logic:**
- premium: total_spend > $1000
- regular: $500 < total_spend <= $1000
- basic: total_spend <= $500

### dim_date
Date dimension for time-based analysis.

| Column | Data Type | Description | Business Rules |
|--------|-----------|-------------|----------------|
| date_key | DATE | Date in YYYY-MM-DD format | Primary key |
| year | INTEGER | Year | 4-digit year |
| quarter | INTEGER | Quarter (1-4) | Derived from month |
| month | INTEGER | Month (1-12) | Derived from date |
| month_name | VARCHAR(20) | Month name | January, February, etc. |
| day_of_year | INTEGER | Day of year (1-366) | Derived from date |
| day_of_month | INTEGER | Day of month (1-31) | Derived from date |
| day_of_week | INTEGER | Day of week (0-6, Sunday=0) | Derived from date |
| day_name | VARCHAR(20) | Day name | Sunday, Monday, etc. |
| is_weekend | BOOLEAN | Weekend indicator | True if Saturday or Sunday |
| is_holiday | BOOLEAN | Holiday indicator | Based on holiday calendar |
| fiscal_year | INTEGER | Fiscal year | Company-specific fiscal calendar |
| fiscal_quarter | INTEGER | Fiscal quarter | Company-specific fiscal calendar |

## Mart Tables

### sales_by_channel
Aggregated sales metrics by channel and date.

| Column | Data Type | Description | Business Rules |
|--------|-----------|-------------|----------------|
| sale_date | DATE | Date of sales | Primary key part 1 |
| channel | VARCHAR(20) | Sales channel | Primary key part 2 |
| transaction_count | INTEGER | Number of transactions | Must be >= 0 |
| total_revenue | DECIMAL(12,2) | Total revenue in USD | Must be >= 0 |
| avg_transaction_value | DECIMAL(10,2) | Average transaction value | total_revenue / transaction_count |
| min_transaction_value | DECIMAL(10,2) | Minimum transaction value | Must be >= 0 |
| max_transaction_value | DECIMAL(10,2) | Maximum transaction value | Must be >= min_transaction_value |
| unique_customers | INTEGER | Number of unique customers | Must be <= transaction_count |
| unique_products | INTEGER | Number of unique products sold | Must be >= 0 |
| rolling_7d_revenue | DECIMAL(12,2) | 7-day rolling average revenue | Calculated over 7 days |
| rolling_7d_transactions | DECIMAL(10,2) | 7-day rolling average transactions | Calculated over 7 days |

### customer_lifetime_value
Customer lifetime value analysis.

| Column | Data Type | Description | Business Rules |
|--------|-----------|-------------|----------------|
| customer_id | UUID | Customer identifier | Primary key |
| first_purchase_date | DATE | Date of first purchase | Must be valid date |
| last_purchase_date | DATE | Date of most recent purchase | Must be >= first_purchase_date |
| total_purchases | INTEGER | Total number of purchases | Must be >= 1 |
| total_revenue | DECIMAL(12,2) | Total revenue from customer | Must be >= 0 |
| avg_order_value | DECIMAL(10,2) | Average order value | total_revenue / total_purchases |
| customer_lifetime_days | INTEGER | Days since first purchase | Current date - first_purchase_date |
| days_since_last_purchase | INTEGER | Days since last purchase | Current date - last_purchase_date |
| customer_segment | VARCHAR(20) | Current customer segment | Based on total_revenue |

## Data Quality Rules

### Completeness
- All required fields must not be null
- Email addresses must be in valid format
- Dates must be valid and within reasonable range

### Accuracy
- Sale amounts must be positive
- Product prices must be reasonable (0 < price < $10,000)
- Customer segments must match business logic

### Consistency
- Customer IDs must exist in customer dimension
- Product IDs must exist in product dimension
- Channel values must be from approved list

### Timeliness
- Data should be processed within 24 hours of ingestion
- Real-time events should be processed within 5 minutes

## ETL Processing Rules

### Bronze Layer
- Minimal transformation
- Preserve original data structure
- Add metadata columns (ingest_date, source, processed_at)

### Silver Layer
- Data cleaning and standardization
- Type conversions and validations
- Business rule enforcement

### Gold Layer
- Star schema implementation
- Referential integrity
- Optimized for query performance

### Mart Layer
- Pre-aggregated metrics
- Business-specific calculations
- Optimized for reporting

## Performance Considerations

### Partitioning Strategy
- Bronze/Silver: Partitioned by ingest_date
- Gold: Partitioned by sale_date
- Marts: Partitioned by date columns

### Indexing Strategy
- Primary keys on all dimension tables
- Foreign key indexes on fact tables
- Composite indexes for common query patterns

### Data Retention
- Bronze: 90 days
- Silver: 1 year
- Gold: 3 years
- Marts: 5 years

## Security and Privacy

### Data Classification
- **Public**: Aggregated metrics and reports
- **Internal**: Detailed transaction data
- **Confidential**: Customer PII and financial data

### Access Controls
- Role-based access control (RBAC)
- Column-level security for sensitive data
- Audit logging for all data access

### Data Masking
- PII fields masked in development environments
- Encryption at rest for sensitive data
- Secure transmission protocols
