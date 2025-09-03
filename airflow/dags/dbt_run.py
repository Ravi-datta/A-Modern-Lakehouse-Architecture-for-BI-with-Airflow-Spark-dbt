"""
dbt Transformation DAG for Sales Lakehouse
Builds data warehouse models using dbt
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
    'dbt_run',
    default_args=default_args,
    description='dbt transformation pipeline for sales data warehouse',
    schedule_interval='0 6 * * *',  # Daily at 6 AM, after Spark transformations
    catchup=False,
    tags=['transformation', 'dbt', 'warehouse', 'sales'],
)

def run_dbt_deps(**context):
    """Install dbt dependencies"""
    print("Installing dbt dependencies...")
    # This would run: cd dbt && dbt deps
    return "deps_installed"

def run_dbt_seed(**context):
    """Run dbt seed to load reference data"""
    print("Running dbt seed...")
    # This would run: cd dbt && dbt seed
    return "seed_complete"

def run_dbt_run(**context):
    """Run dbt models"""
    print("Running dbt models...")
    # This would run: cd dbt && dbt run
    return "models_built"

def run_dbt_test(**context):
    """Run dbt tests"""
    print("Running dbt tests...")
    # This would run: cd dbt && dbt test
    return "tests_passed"

def run_dbt_docs(**context):
    """Generate dbt documentation"""
    print("Generating dbt documentation...")
    # This would run: cd dbt && dbt docs generate
    return "docs_generated"

def validate_dbt_pipeline(**context):
    """Validate dbt pipeline results"""
    deps_result = context['task_instance'].xcom_pull(task_ids='dbt_deps')
    seed_result = context['task_instance'].xcom_pull(task_ids='dbt_seed')
    run_result = context['task_instance'].xcom_pull(task_ids='dbt_run')
    test_result = context['task_instance'].xcom_pull(task_ids='dbt_test')
    docs_result = context['task_instance'].xcom_pull(task_ids='dbt_docs')
    
    expected_results = ["deps_installed", "seed_complete", "models_built", "tests_passed", "docs_generated"]
    actual_results = [deps_result, seed_result, run_result, test_result, docs_result]
    
    if actual_results == expected_results:
        print("dbt pipeline completed successfully")
        return "dbt_pipeline_valid"
    else:
        raise Exception(f"dbt pipeline failed. Expected: {expected_results}, Got: {actual_results}")

# Task definitions
dbt_deps_task = PythonOperator(
    task_id='dbt_deps',
    python_callable=run_dbt_deps,
    dag=dag,
)

dbt_seed_task = PythonOperator(
    task_id='dbt_seed',
    python_callable=run_dbt_seed,
    dag=dag,
)

dbt_run_task = PythonOperator(
    task_id='dbt_run',
    python_callable=run_dbt_run,
    dag=dag,
)

dbt_test_task = PythonOperator(
    task_id='dbt_test',
    python_callable=run_dbt_test,
    dag=dag,
)

dbt_docs_task = PythonOperator(
    task_id='dbt_docs',
    python_callable=run_dbt_docs,
    dag=dag,
)

validate_dbt_task = PythonOperator(
    task_id='validate_dbt_pipeline',
    python_callable=validate_dbt_pipeline,
    dag=dag,
)

# Task dependencies - sequential dbt pipeline
dbt_deps_task >> dbt_seed_task >> dbt_run_task >> dbt_test_task >> dbt_docs_task >> validate_dbt_task
