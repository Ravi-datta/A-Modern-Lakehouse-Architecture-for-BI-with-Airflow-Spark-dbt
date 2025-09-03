"""
Spark Structured Streaming Job for Sales Lakehouse
Processes real-time Kafka events
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import sys

def create_spark_session():
    """Create Spark session with streaming configurations"""
    return SparkSession.builder \
        .appName("SalesLakehouse-Streaming") \
        .config("spark.sql.streaming.checkpointLocation", "/data/checkpoints/streaming") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.streaming.schemaInference", "true") \
        .getOrCreate()

def process_streaming_events(spark):
    """Process streaming events from Kafka"""
    print("Starting streaming job...")
    
    # Read from Kafka
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "web_sales_events") \
        .option("startingOffsets", "latest") \
        .load()
    
    # Parse JSON events
    schema = StructType([
        StructField("sale_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("product_id", StringType()),
        StructField("amount", DoubleType()),
        StructField("timestamp", TimestampType()),
        StructField("channel", StringType())
    ])
    
    parsed_df = kafka_df \
        .select(from_json(col("value").cast("string"), schema).alias("data")) \
        .select("data.*") \
        .withColumn("ingest_date", current_date()) \
        .withColumn("processed_at", current_timestamp())
    
    # Write to bronze layer (Delta format for streaming)
    query = parsed_df.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", "/data/checkpoints/streaming_bronze") \
        .partitionBy("ingest_date") \
        .trigger(processingTime="30 seconds") \
        .start("/data/bronze/streaming_sales")
    
    # Aggregate for real-time metrics
    aggregated_df = parsed_df \
        .withWatermark("timestamp", "1 hour") \
        .groupBy(
            window("timestamp", "5 minutes"),
            "channel"
        ) \
        .agg(
            count("*").alias("event_count"),
            sum("amount").alias("total_amount"),
            avg("amount").alias("avg_amount")
        )
    
    # Write aggregations to warehouse
    agg_query = aggregated_df.writeStream \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://postgres:5432/sales_warehouse") \
        .option("dbtable", "real_time_metrics") \
        .option("user", "sales") \
        .option("password", "sales123") \
        .option("driver", "org.postgresql.Driver") \
        .outputMode("update") \
        .option("checkpointLocation", "/data/checkpoints/streaming_warehouse") \
        .trigger(processingTime="1 minute") \
        .start()
    
    # Wait for termination
    spark.streams.awaitAnyTermination()

def main():
    # Create Spark session
    spark = create_spark_session()
    
    try:
        process_streaming_events(spark)
    except Exception as e:
        print(f"Streaming job failed: {str(e)}")
        sys.exit(1)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
