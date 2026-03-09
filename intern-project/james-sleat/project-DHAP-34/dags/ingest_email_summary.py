from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime
import pandas as pd
import yaml

# Paths inside the Docker container
PROJECT_PATH = "/opt/airflow/email_thread_summary"
CSV_PATH = f"{PROJECT_PATH}/sample_data/email_thread_summary.csv"
SCHEMA_PATH = f"{PROJECT_PATH}/config/schema_expected.yaml"
SQL_PATH = f"{PROJECT_PATH}/config/create_table.sql"

def validate_csv_data():
    # Load your YAML schema
    with open(SCHEMA_PATH, 'r') as f:
        schema = yaml.safe_load(f)
    
    # Load the Kaggle dataset
    df = pd.read_csv(CSV_PATH)
    
    # Check if all expected columns exist
    expected_cols = [col['name'] for col in schema['columns']]
    if not all(col in df.columns for col in expected_cols):
        raise ValueError(f"CSV columns do not match schema_expected.yaml!")
    
    print(f"Validation passed for {len(df)} rows.")

with DAG(
    dag_id='email_thread_ingestion_v1',
    start_date=datetime(2026, 3, 9),
    schedule_interval=None,
    catchup=False
) as dag:

    # Task 1: Create the table in Postgres using your .sql file
    create_table = PostgresOperator(
        task_id='create_postgres_table',
        postgres_conn_id='postgres_default',
        sql=open(SQL_PATH).read()
    )

    # Task 2: Validate the CSV against your YAML schema
    validate_data = PythonOperator(
        task_id='validate_csv_schema',
        python_callable=validate_csv_data
    )

    create_table >> validate_data