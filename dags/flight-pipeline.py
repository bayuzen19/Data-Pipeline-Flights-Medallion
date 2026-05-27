import sys
from pathlib import Path

AIRFLOW_HOME = Path("/opt/airflow")

#setting path to find script
if str(AIRFLOW_HOME) not in sys.path:
    sys.path.insert(0, str(AIRFLOW_HOME))

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from scripts.bronze_layer import run_bronze_ingestion
from scripts.silver_layer import run_silver_transform    
from scripts.gold_layer import run_gold_layer
from scripts.snowflake_implementation import snowflake_load


default_args = {
    "owner":"airflow",
    "retries":2,
    "retry_delay": timedelta(minutes=5)
}


with DAG(
    dag_id="fligths_ops_medallion_pipeline",
    default_args = default_args,
    start_date=datetime(2026,5,25),
    schedule_interval="0 */3 * * *",
    catchup=False
) as dag:
    
    bronze = PythonOperator(
        task_id="bronze_ingestion",
        python_callable=run_bronze_ingestion
    )
    
    silver = PythonOperator(
        task_id="silver_transform",
        python_callable=run_silver_transform
    )
    
    gold = PythonOperator(
        task_id="gold_layer",
        python_callable=run_gold_layer
    )
    
    snowflake = PythonOperator(
        task_id="snowflake_load",
        python_callable=snowflake_load
    )
    
    bronze >> silver >> gold >> snowflake