from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.apache.hive.operators.hive import HiveOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "depends_on_past": False
}

with DAG(
    dag_id="logs_ingestion_to_hive",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    description="Ingest raw logs from HDFS to Hive table with daily partitions",
    tags=["logs", "ingestion", "hive"]
) as dag:

    # 1️⃣ Move raw logs to HDFS (from local logs directory)
    # Note: Requires Docker socket access or HDFS client in Airflow container
    ingest_to_hdfs = BashOperator(
        task_id="ingest_raw_logs_to_hdfs",
        bash_command="""
        # Create partition directory in HDFS
        docker exec namenode hdfs dfs -mkdir -p /logs/raw/year={{ execution_date.strftime('%Y') }}/month={{ execution_date.strftime('%m') }}/day={{ execution_date.strftime('%d') }}/hour=00 || true
        
        # Copy logs to HDFS (assuming logs volume is mounted in namenode)
        docker exec namenode bash -c "
            if [ -f /logs/system.log ]; then
                hdfs dfs -put -f /logs/system.log /logs/raw/year={{ execution_date.strftime('%Y') }}/month={{ execution_date.strftime('%m') }}/day={{ execution_date.strftime('%d') }}/hour=00/ || echo 'File already exists or copied'
            else
                echo 'Warning: /logs/system.log not found. Ensure logs volume is mounted in namenode container.'
            fi
        " || echo "Note: If docker exec fails, ensure Airflow has Docker socket access"
        
        # Set permissions
        docker exec namenode hdfs dfs -chmod -R 777 /logs/raw || true
        """
    )

    # 2️⃣ Create / Refresh Hive raw table (if not exists)
    create_raw_table = HiveOperator(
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

    # 3️⃣ Add partition for current date
    add_partition = HiveOperator(
        task_id="add_raw_partition",
        hive_cli_conn_id="hive_default",
        hql="""
        USE log_analytics;
        
        ALTER TABLE raw_logs
        ADD IF NOT EXISTS PARTITION (
            year={{ execution_date.strftime('%Y') }},
            month={{ execution_date.strftime('%m') }},
            day={{ execution_date.strftime('%d') }},
            hour=00
        )
        LOCATION 'hdfs://namenode:9000/logs/raw/year={{ execution_date.strftime('%Y') }}/month={{ execution_date.strftime('%m') }}/day={{ execution_date.strftime('%d') }}/hour=00';
        """
    )

    # 4️⃣ Repair table to discover partitions
    repair_table = HiveOperator(
        task_id="repair_raw_table",
        hive_cli_conn_id="hive_default",
        hql="""
        USE log_analytics;
        MSCK REPAIR TABLE raw_logs;
        """
    )

    ingest_to_hdfs >> create_raw_table >> add_partition >> repair_table
