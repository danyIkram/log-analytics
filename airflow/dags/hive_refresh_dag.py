from airflow import DAG
from airflow.providers.apache.hive.operators.hive import HiveOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "depends_on_past": False
}

with DAG(
    dag_id="refresh_hive_partitions",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    description="Refresh Hive table partitions using MSCK REPAIR for clean_logs table",
    tags=["hive", "maintenance", "partitions"]
) as dag:

    refresh_clean_logs = HiveOperator(
        task_id="refresh_clean_logs_partitions",
        hive_cli_conn_id="hive_default",
        hql="""
        USE log_analytics;
        MSCK REPAIR TABLE clean_logs;
        """
    )
