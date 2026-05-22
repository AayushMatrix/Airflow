"""
Airflow DAG using Context Manager Pattern (with statement)

This is the modern, recommended approach. The `with` statement creates a DAG
context, and all operators defined within it are automatically added to the DAG.

Advantages:
- Clean and readable syntax
- Automatic DAG association with operators
- Pythonic and intuitive for developers
- Easy to understand and maintain
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# Define Python functions for tasks
def extract_data():
    """Extract data from source"""
    print("Extracting data from database...")
    return {"rows": 1000, "status": "success"}

def load_data(ti):
    """Load data to destination"""
    data = ti.xcom_pull(task_ids='extract')
    print(f"Loading {data['rows']} rows to warehouse...")
    return {"rows_loaded": data['rows'], "status": "success"}

default_args = {
    'owner': 'data_team',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}


with DAG(
    dag_id='etl_pipeline_with_context',
    default_args=default_args,
    description='ETL Pipeline using Context Manager Pattern',
    schedule_interval='@daily',
    catchup=False,
    tags=['etl', 'context-manager'],
) as dag:
    
  
    extract_task = PythonOperator(
        task_id='extract',
        python_callable=extract_data,
    )
    

    load_task = PythonOperator(
        task_id='load',
        python_callable=load_data,
        provide_context=True,
    )
    
  
    extract_task >> load_task
