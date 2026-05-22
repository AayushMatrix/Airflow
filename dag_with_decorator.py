"""
Airflow DAG using Decorator Pattern

This is the latest (2.0+) and most Pythonic approach. Decorators automatically
handle DAG and task creation, reducing boilerplate significantly.

Advantages:
- Least amount of code
- Very Pythonic with @dag and @task decorators
- Automatic dependency inference with XComs
- Data flows naturally like function returns
"""

from airflow.decorators import dag, task
from datetime import datetime, timedelta


default_args = {
    'owner': 'data_team',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

@dag(
    dag_id='etl_pipeline_with_decorator',
    default_args=default_args,
    description='ETL Pipeline using Decorator Pattern',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['etl', 'decorator', 'pythonic'],
)
def create_etl_pipeline():

    
    @task
    def extract_data():
        """Extract data from source"""
        print("Extracting data from database...")
        return {"rows": 1000, "source": "database"}
    
    @task
    def load_data(extracted_data):
        """Load data to destination"""
        print(f"Loading {extracted_data['rows']} rows to warehouse...")
        return {
            "rows_loaded": extracted_data["rows"],
            "destination": "data_warehouse",
            "status": "success"
        }
    
  
    extracted = extract_data()
    load_data(extracted)


etl_dag = create_etl_pipeline()
