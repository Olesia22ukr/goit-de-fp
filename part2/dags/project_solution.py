"""
Фінальний проєкт, частина 2. Етап 4: Airflow DAG, який послідовно запускає три Spark-скрипти
landing_to_bronze.py -> bronze_to_silver.py -> silver_to_gold.py
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

JOBS_DIR = "/opt/airflow/dags/fp_jobs"

with DAG(
    dag_id="olesia_petrovska_fp_datalake",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["olesia_petrovska"],
) as dag:

    landing_to_bronze = BashOperator(
        task_id="landing_to_bronze",
        bash_command=f"python {JOBS_DIR}/landing_to_bronze.py",
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=f"python {JOBS_DIR}/bronze_to_silver.py",
    )

    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=f"python {JOBS_DIR}/silver_to_gold.py",
    )

    landing_to_bronze >> bronze_to_silver >> silver_to_gold
