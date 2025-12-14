from airflow import DAG
from airflow.providers.apache.hive.operators.hive import HiveOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "depends_on_past": False
}

with DAG(
    dag_id="hive_setup",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,  # Run manually only
    catchup=False,
    description="Initialize Hive database and tables for log analytics",
    tags=["hive", "setup", "initialization"]
) as dag:

    # 1️⃣ Create database
    create_database = HiveOperator(
        task_id="create_log_analytics_database",
        hive_cli_conn_id="hive_default",
        hql="""
        CREATE DATABASE IF NOT EXISTS log_analytics;
        """
    )

    # 2️⃣ Create raw_logs table
    create_raw_logs_table = HiveOperator(
        task_id="create_raw_logs_table",
        hive_cli_conn_id="hive_default",
        hql="""
        USE log_analytics;
        
        CREATE EXTERNAL TABLE IF NOT EXISTS raw_logs (
            log_line STRING,
            ingestion_timestamp TIMESTAMP
        )
        PARTITIONED BY (
            year INT,
            month INT,
            day INT,
            hour INT
        )
        STORED AS TEXTFILE
        LOCATION 'hdfs://namenode:9000/logs/raw';
        """
    )

    # 3️⃣ Create clean_logs table
    create_clean_logs_table = HiveOperator(
        task_id="create_clean_logs_table",
        hive_cli_conn_id="hive_default",
        hql="""
        USE log_analytics;
        
        CREATE EXTERNAL TABLE IF NOT EXISTS clean_logs (
            line_id STRING,
            month STRING,
            date STRING,
            time STRING,
            level STRING,
            component STRING,
            pid STRING,
            content STRING,
            event_id STRING,
            template STRING,
            processed_at TIMESTAMP,
            error_category STRING
        )
        PARTITIONED BY (
            year INT,
            month_part INT,
            day INT
        )
        STORED AS PARQUET
        LOCATION 'hdfs://namenode:9000/logs/processed';
        """
    )

    # 4️⃣ Create aggregated_metrics table
    create_aggregated_metrics_table = HiveOperator(
        task_id="create_aggregated_metrics_table",
        hive_cli_conn_id="hive_default",
        hql="""
        USE log_analytics;
        
        CREATE EXTERNAL TABLE IF NOT EXISTS aggregated_metrics (
            window_start TIMESTAMP,
            window_end TIMESTAMP,
            service STRING,
            endpoint STRING,
            errors INT,
            requests INT,
            hits BIGINT,
            rank INT,
            metric STRING,
            date STRING
        )
        PARTITIONED BY (
            year INT,
            month INT,
            day INT
        )
        STORED AS PARQUET
        LOCATION 'hdfs://namenode:9000/lake/aggregated_metrics';
        """
    )

    # Task dependencies
    create_database >> [create_raw_logs_table, create_clean_logs_table, create_aggregated_metrics_table]

