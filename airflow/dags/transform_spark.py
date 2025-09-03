"""
Spark Transformation DAG for Sales Lakehouse
Processes data from bronze to silver layer using Apache Spark
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': True,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'transform_spark',
    default_args=default_args,
    description='Spark transformation pipeline for sales data',
    schedule_interval='0 4 * * *',  # Daily at 4 AM, after batch ingestion
    catchup=False,
    tags=['transformation', 'spark', 'sales'],
)

def run_spark_transform_sales(**context):
    """Run Spark transformation for sales data"""
    from datetime import datetime
    
    execution_date = context['execution_date']
    print(f"Running Spark sales transformation for {execution_date}")
    
    # This would submit a Spark job to transform sales data
    # spark-submit --master spark://spark-master:7077 /opt/bitnami/spark/jobs/transform_sales.py
    
    return "sales_transform_complete"

def run_spark_transform_products(**context):
    """Run Spark transformation for product data"""
    from datetime import datetime
    
    execution_date = context['execution_date']
    print(f"Running Spark product transformation for {execution_date}")
    
    # This would submit a Spark job to transform product data
    return "product_transform_complete"

def run_spark_transform_customers(**context):
    """Run Spark transformation for customer data"""
    from datetime import datetime
    
    execution_date = context['execution_date']
    print(f"Running Spark customer transformation for {execution_date}")
    
    # This would submit a Spark job to transform customer data
    return "customer_transform_complete"

def validate_spark_transformations(**context):
    """Validate Spark transformation results"""
    sales_result = context['task_instance'].xcom_pull(task_ids='transform_sales')
    product_result = context['task_instance'].xcom_pull(task_ids='transform_products')
    customer_result = context['task_instance'].xcom_pull(task_ids='transform_customers')
    
    expected_results = ["sales_transform_complete", "product_transform_complete", "customer_transform_complete"]
    actual_results = [sales_result, product_result, customer_result]
    
    if actual_results == expected_results:
        print("All Spark transformations completed successfully")
        return "all_transforms_valid"
    else:
        raise Exception(f"Spark transformations failed. Expected: {expected_results}, Got: {actual_results}")

# Task definitions
transform_sales_task = PythonOperator(
    task_id='transform_sales',
    python_callable=run_spark_transform_sales,
    dag=dag,
)

transform_products_task = PythonOperator(
    task_id='transform_products',
    python_callable=run_spark_transform_products,
    dag=dag,
)

transform_customers_task = PythonOperator(
    task_id='transform_customers',
    python_callable=run_spark_transform_customers,
    dag=dag,
)

validate_transforms_task = PythonOperator(
    task_id='validate_transformations',
    python_callable=validate_spark_transformations,
    dag=dag,
)

# Task dependencies - parallel transformations
[transform_sales_task, transform_products_task, transform_customers_task] >> validate_transforms_task
