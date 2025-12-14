from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "depends_on_past": False
}

with DAG(
    dag_id="daily_log_aggregations",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="0 1 * * *",  # tous les jours à 01:00
    catchup=False,
    description="Run daily Spark aggregation job for log analytics",
    tags=["spark", "aggregation", "daily", "logs"]
) as dag:

    run_spark_job = BashOperator(
        task_id="run_daily_aggregation",
        bash_command="""
        # Execute Spark batch aggregation job in spark-master container
        # Note: Uses spark_batch_aggregation.py from ./scripts/pyspark directory
        # Scripts are mounted at /opt/spark-apps/scripts in Spark containers
        # Pass execution date as parameter (YYYY-MM-DD format)
        docker exec spark-master spark-submit \
          --master spark://spark-master:7077 \
          --deploy-mode client \
          --jars /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.1.1.jar,/opt/spark/jars/kafka-clients-2.8.0.jar \
          /opt/spark-apps/scripts/pyspark/spark_batch_aggregation.py \
          {{ execution_date.strftime('%Y-%m-%d') }} \
          hive || echo "Error: spark_batch_aggregation.py not found. Please check the script path."
        """
    )
