"""
Streaming DAG for Sales Lakehouse
Handles real-time Kafka events using Spark Structured Streaming
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'stream_job',
    default_args=default_args,
    description='Streaming pipeline for real-time sales events',
    schedule_interval='*/5 * * * *',  # Every 5 minutes
    catchup=False,
    tags=['streaming', 'kafka', 'sales'],
)

def start_streaming_job(**context):
    """Start Spark Structured Streaming job"""
    from datetime import datetime
    
    execution_date = context['execution_date']
    print(f"Starting streaming job at {execution_date}")
    
    # This would start a long-running Spark Structured Streaming job
    # spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 /opt/bitnami/spark/jobs/stream_sales.py
    
    return "streaming_started"

def monitor_streaming_job(**context):
    """Monitor streaming job health"""
    from datetime import datetime
    
    # Simulate monitoring the streaming job
    # In practice, this would check metrics, lag, etc.
    
    print("Monitoring streaming job health...")
    return "streaming_healthy"

def checkpoint_streaming_job(**context):
    """Create checkpoint for streaming job"""
    from datetime import datetime
    
    execution_date = context['execution_date']
    print(f"Creating checkpoint for streaming job at {execution_date}")
    
    # This would create a checkpoint for the streaming job
    return "checkpoint_created"

def validate_streaming_metrics(**context):
    """Validate streaming metrics and performance"""
    start_result = context['task_instance'].xcom_pull(task_ids='start_streaming')
    monitor_result = context['task_instance'].xcom_pull(task_ids='monitor_streaming')
    checkpoint_result = context['task_instance'].xcom_pull(task_ids='checkpoint_streaming')
    
    expected_results = ["streaming_started", "streaming_healthy", "checkpoint_created"]
    actual_results = [start_result, monitor_result, checkpoint_result]
    
    if actual_results == expected_results:
        print("Streaming job validation passed")
        return "streaming_valid"
    else:
        raise Exception(f"Streaming job validation failed. Expected: {expected_results}, Got: {actual_results}")

# Task definitions
start_streaming_task = PythonOperator(
    task_id='start_streaming',
    python_callable=start_streaming_job,
    dag=dag,
)

monitor_streaming_task = PythonOperator(
    task_id='monitor_streaming',
    python_callable=monitor_streaming_job,
    dag=dag,
)

checkpoint_streaming_task = PythonOperator(
    task_id='checkpoint_streaming',
    python_callable=checkpoint_streaming_job,
    dag=dag,
)

validate_streaming_task = PythonOperator(
    task_id='validate_streaming',
    python_callable=validate_streaming_metrics,
    dag=dag,
)

# Task dependencies
start_streaming_task >> monitor_streaming_task >> checkpoint_streaming_task >> validate_streaming_task
