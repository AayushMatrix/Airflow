"""
Airflow DAG using Traditional Explicit Pattern

This is the original, most explicit approach. Every operator is instantiated
manually and dependencies are set explicitly.

Advantages:
- Very explicit and clear about what's happening
- Full control over every aspect
- Compatible with all Airflow versions
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# Define Python functions for tasks
def extract_data(**context):
    """Extract data from source"""
    ti = context['task_instance']
    data = {"rows": 1000, "source": "database"}
    ti.xcom_push(key='extracted_data', value=data)
    print(f"Extracted {data['rows']} rows")
    return data

def load_data(**context):
    """Load data to destination"""
    ti = context['task_instance']
    extracted = ti.xcom_pull(task_ids='extract', key='extracted_data')
    
    result = {
        "rows_loaded": extracted["rows"],
        "destination": "data_warehouse",
        "status": "success"
    }
    ti.xcom_push(key='load_result', value=result)
    print(f"Loaded {extracted['rows']} rows to warehouse")
    return result


default_args = {
    'owner': 'data_team',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}


dag = DAG(
    dag_id='etl_pipeline_traditional',
    default_args=default_args,
    description='ETL Pipeline using Traditional Explicit Pattern',
    schedule_interval='@daily',
    catchup=False,
    tags=['etl', 'traditional', 'explicit'],
)


extract_task = PythonOperator(
    task_id='extract',
    python_callable=extract_data,
    provide_context=True,
    dag=dag,
)

load_task = PythonOperator(
    task_id='load',
    python_callable=load_data,
    provide_context=True,
    dag=dag,
)


extract_task >> load_task
