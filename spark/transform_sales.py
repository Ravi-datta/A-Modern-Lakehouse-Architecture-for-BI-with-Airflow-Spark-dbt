"""
Spark Transformation Job for Sales Lakehouse
Transforms data from bronze to silver layer
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import sys
from datetime import datetime

def create_spark_session():
    """Create Spark session with necessary configurations"""
    return SparkSession.builder \
        .appName("SalesLakehouse-Transform") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .getOrCreate()

def transform_sales_data(spark, process_date):
    """Transform sales data from bronze to silver"""
    print(f"Transforming sales data for {process_date}")
    
    # Read bronze sales data
    web_sales = spark.read.parquet(f"/data/bronze/web_sales/ingest_date={process_date}")
    store_sales = spark.read.parquet(f"/data/bronze/store_sales/ingest_date={process_date}")
    
    # Union all sales data
    all_sales = web_sales.union(store_sales)
    
    # Apply transformations
    transformed_sales = all_sales \
        .withColumn("sale_id", expr("uuid()")) \
        .withColumn("sale_date", to_date(col("sale_timestamp"))) \
        .withColumn("sale_amount", round(col("amount"), 2)) \
        .withColumn("customer_id", coalesce(col("customer_id"), lit("unknown"))) \
        .withColumn("product_id", coalesce(col("product_id"), lit("unknown"))) \
        .withColumn("channel", 
                   when(col("source") == "web_sales", "web")
                   .when(col("source") == "store_sales", "store")
                   .otherwise("unknown")) \
        .withColumn("processed_at", current_timestamp())
    
    # Write to silver layer
    transformed_sales.write.mode("append") \
        .partitionBy("sale_date") \
        .parquet("/data/silver/sales")
    
    print(f"Sales transformation complete: {transformed_sales.count()} rows")

def transform_product_data(spark, process_date):
    """Transform product data from bronze to silver"""
    print(f"Transforming product data for {process_date}")
    
    # Read product data
    products = spark.read.parquet(f"/data/bronze/products/ingest_date={process_date}")
    
    # Apply transformations
    transformed_products = products \
        .withColumn("product_id", coalesce(col("product_id"), expr("uuid()"))) \
        .withColumn("product_name", trim(col("name"))) \
        .withColumn("category", lower(col("category"))) \
        .withColumn("price", round(col("price"), 2)) \
        .withColumn("is_active", col("active").cast("boolean")) \
        .withColumn("processed_at", current_timestamp())
    
    # Write to silver layer
    transformed_products.write.mode("append") \
        .parquet("/data/silver/products")
    
    print(f"Product transformation complete: {transformed_products.count()} rows")

def transform_customer_data(spark, process_date):
    """Transform customer data from bronze to silver"""
    print(f"Transforming customer data for {process_date}")
    
    # Read customer data
    customers = spark.read.parquet(f"/data/bronze/customers/ingest_date={process_date}")
    
    # Apply transformations
    transformed_customers = customers \
        .withColumn("customer_id", coalesce(col("customer_id"), expr("uuid()"))) \
        .withColumn("email", lower(trim(col("email")))) \
        .withColumn("first_name", initcap(trim(col("first_name")))) \
        .withColumn("last_name", initcap(trim(col("last_name")))) \
        .withColumn("segment", 
                   when(col("total_spend") > 1000, "premium")
                   .when(col("total_spend") > 500, "regular")
                   .otherwise("basic")) \
        .withColumn("processed_at", current_timestamp())
    
    # Write to silver layer
    transformed_customers.write.mode("append") \
        .parquet("/data/silver/customers")
    
    print(f"Customer transformation complete: {transformed_customers.count()} rows")

def main():
    if len(sys.argv) != 2:
        print("Usage: transform_sales.py <process_date>")
        sys.exit(1)
    
    process_date = sys.argv[1]
    
    # Create Spark session
    spark = create_spark_session()
    
    try:
        # Transform all data
        transform_sales_data(spark, process_date)
        transform_product_data(spark, process_date)
        transform_customer_data(spark, process_date)
        
        print("Transformations completed successfully")
        
    except Exception as e:
        print(f"Transformations failed: {str(e)}")
        sys.exit(1)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
