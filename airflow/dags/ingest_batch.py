"""
Batch Ingestion DAG for Sales Lakehouse
Handles CSV dumps, MySQL exports, and REST API data
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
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
    'ingest_batch',
    default_args=default_args,
    description='Batch ingestion pipeline for sales data',
    schedule_interval='0 2 * * *',  # Daily at 2 AM
    catchup=False,
    tags=['ingestion', 'batch', 'sales'],
)

def ingest_csv_data(**context):
    """Ingest CSV data from web sales"""
    import os
    from datetime import datetime
    
    # Simulate CSV ingestion
    ingest_date = context['execution_date'].strftime('%Y-%m-%d')
    
    # Create ingestion record
    context['task_instance'].xcom_push(
        key='csv_ingest_date',
        value=ingest_date
    )
    
    print(f"Ingesting CSV data for {ingest_date}")
    return f"csv_ingested_{ingest_date}"

def ingest_mysql_data(**context):
    """Ingest MySQL data from store sales"""
    import os
    from datetime import datetime
    
    ingest_date = context['execution_date'].strftime('%Y-%m-%d')
    
    context['task_instance'].xcom_push(
        key='mysql_ingest_date',
        value=ingest_date
    )
    
    print(f"Ingesting MySQL data for {ingest_date}")
    return f"mysql_ingested_{ingest_date}"

def ingest_api_data(**context):
    """Ingest API data from marketing spend"""
    import requests
    from datetime import datetime
    
    ingest_date = context['execution_date'].strftime('%Y-%m-%d')
    
    # Simulate API call
    api_url = "http://api.example.com/marketing-spend"
    # response = requests.get(api_url, params={'date': ingest_date})
    
    context['task_instance'].xcom_push(
        key='api_ingest_date',
        value=ingest_date
    )
    
    print(f"Ingesting API data for {ingest_date}")
    return f"api_ingested_{ingest_date}"

def run_spark_batch_ingest(**context):
    """Run Spark batch ingestion job"""
    csv_date = context['task_instance'].xcom_pull(task_ids='ingest_csv', key='csv_ingest_date')
    mysql_date = context['task_instance'].xcom_pull(task_ids='ingest_mysql', key='mysql_ingest_date')
    api_date = context['task_instance'].xcom_pull(task_ids='ingest_api', key='api_ingest_date')
    
    print(f"Running Spark batch ingestion for dates: {csv_date}, {mysql_date}, {api_date}")
    
    # This would typically submit a Spark job
    # For now, we'll simulate the process
    return "spark_batch_complete"

def validate_ingestion(**context):
    """Validate ingestion results"""
    spark_result = context['task_instance'].xcom_pull(task_ids='run_spark_batch_ingest')
    
    if spark_result == "spark_batch_complete":
        print("Batch ingestion validation passed")
        return "validation_passed"
    else:
        raise Exception("Batch ingestion validation failed")

# Task definitions
ingest_csv_task = PythonOperator(
    task_id='ingest_csv',
    python_callable=ingest_csv_data,
    dag=dag,
)

ingest_mysql_task = PythonOperator(
    task_id='ingest_mysql',
    python_callable=ingest_mysql_data,
    dag=dag,
)

ingest_api_task = PythonOperator(
    task_id='ingest_api',
    python_callable=ingest_api_data,
    dag=dag,
)

spark_batch_task = PythonOperator(
    task_id='run_spark_batch_ingest',
    python_callable=run_spark_batch_ingest,
    dag=dag,
)

validate_task = PythonOperator(
    task_id='validate_ingestion',
    python_callable=validate_ingestion,
    dag=dag,
)

# Task dependencies
[ingest_csv_task, ingest_mysql_task, ingest_api_task] >> spark_batch_task >> validate_task
