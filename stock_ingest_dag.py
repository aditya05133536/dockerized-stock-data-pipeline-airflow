from datetime import datetime, timedelta
import os, sys
from airflow import DAG
from airflow.operators.python import PythonOperator

SCRIPTS_DIR = "/opt/airflow/scripts"
if SCRIPTS_DIR not in sys.path:
    sys.path.append(SCRIPTS_DIR)

from fetch_and_store import ingest_symbols

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

schedule = os.getenv("SCHEDULE_CRON", "0 * * * *")

with DAG(
    dag_id="stock_ingest_dag",
    default_args=default_args,
    description="Fetch JSON stock data from Alpha Vantage and upsert into Postgres",
    schedule_interval=schedule,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["stocks", "alpha_vantage", "postgres"],
) as dag:

    def _run_ingest(**context):
        symbols_env = os.getenv("SYMBOLS", "AAPL,MSFT")
        symbols = [s.strip() for s in symbols_env.split(",")]
        inserted = ingest_symbols(symbols)
        print(f"Inserted/updated rows: {inserted}")

    ingest_task = PythonOperator(
        task_id="fetch_and_upsert_stocks",
        python_callable=_run_ingest,
        provide_context=True,
    )

    ingest_task
