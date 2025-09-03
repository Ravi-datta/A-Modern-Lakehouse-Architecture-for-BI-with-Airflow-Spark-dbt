"""
Spark Batch Ingestion Job for Sales Lakehouse
Processes CSV, MySQL, and API data sources into bronze layer
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import sys
from datetime import datetime

def create_spark_session():
    """Create Spark session with necessary configurations"""
    return SparkSession.builder \
        .appName("SalesLakehouse-BatchIngest") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .getOrCreate()

def ingest_csv_data(spark, ingest_date):
    """Ingest CSV data from web sales"""
    print(f"Ingesting CSV data for {ingest_date}")
    
    # Read CSV data
    csv_df = spark.read.csv(
        f"/data/raw/web_sales_{ingest_date}.csv",
        header=True,
        inferSchema=True
    )
    
    # Add metadata columns
    csv_df = csv_df.withColumn("ingest_date", lit(ingest_date)) \
                   .withColumn("source", lit("web_sales")) \
                   .withColumn("processed_at", current_timestamp())
    
    # Write to bronze layer
    csv_df.write.mode("append") \
        .partitionBy("ingest_date") \
        .parquet("/data/bronze/web_sales")
    
    print(f"CSV ingestion complete: {csv_df.count()} rows")

def ingest_mysql_data(spark, ingest_date):
    """Ingest MySQL data from store sales"""
    print(f"Ingesting MySQL data for {ingest_date}")
    
    # Read MySQL export data
    mysql_df = spark.read.csv(
        f"/data/raw/store_sales_{ingest_date}.csv",
        header=True,
        inferSchema=True
    )
    
    # Add metadata columns
    mysql_df = mysql_df.withColumn("ingest_date", lit(ingest_date)) \
                       .withColumn("source", lit("store_sales")) \
                       .withColumn("processed_at", current_timestamp())
    
    # Write to bronze layer
    mysql_df.write.mode("append") \
        .partitionBy("ingest_date") \
        .parquet("/data/bronze/store_sales")
    
    print(f"MySQL ingestion complete: {mysql_df.count()} rows")

def ingest_api_data(spark, ingest_date):
    """Ingest API data from marketing spend"""
    print(f"Ingesting API data for {ingest_date}")
    
    # Read API data
    api_df = spark.read.json(f"/data/raw/marketing_spend_{ingest_date}.json")
    
    # Add metadata columns
    api_df = api_df.withColumn("ingest_date", lit(ingest_date)) \
                   .withColumn("source", lit("marketing_api")) \
                   .withColumn("processed_at", current_timestamp())
    
    # Write to bronze layer
    api_df.write.mode("append") \
        .partitionBy("ingest_date") \
        .parquet("/data/bronze/marketing_spend")
    
    print(f"API ingestion complete: {api_df.count()} rows")

def main():
    if len(sys.argv) != 2:
        print("Usage: batch_ingest.py <ingest_date>")
        sys.exit(1)
    
    ingest_date = sys.argv[1]
    
    # Create Spark session
    spark = create_spark_session()
    
    try:
        # Ingest all data sources
        ingest_csv_data(spark, ingest_date)
        ingest_mysql_data(spark, ingest_date)
        ingest_api_data(spark, ingest_date)
        
        print("Batch ingestion completed successfully")
        
    except Exception as e:
        print(f"Batch ingestion failed: {str(e)}")
        sys.exit(1)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
