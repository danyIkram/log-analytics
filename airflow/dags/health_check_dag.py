from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.apache.hive.operators.hive import HiveOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "depends_on_past": False
}

with DAG(
    dag_id="health_check",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="@hourly",  # Run every hour
    catchup=False,
    description="Health check for all services in the big data pipeline",
    tags=["monitoring", "health", "infrastructure"]
) as dag:

    # 1️⃣ Check HDFS NameNode
    check_hdfs = BashOperator(
        task_id="check_hdfs_namenode",
        bash_command="""
        echo "🔍 Checking HDFS NameNode..."
        if docker exec namenode hdfs dfsadmin -report > /dev/null 2>&1; then
            echo "✅ HDFS NameNode is accessible"
            docker exec namenode hdfs dfsadmin -report | head -20
        else
            echo "❌ HDFS NameNode is not accessible"
            exit 1
        fi
        """
    )

    # 2️⃣ Check HDFS Space
    check_hdfs_space = BashOperator(
        task_id="check_hdfs_space",
        bash_command="""
        echo "💾 Checking HDFS disk space..."
        docker exec namenode hdfs dfs -df -h | tail -1 || echo "⚠️  Could not check HDFS space"
        """
    )

    # 3️⃣ Check Hive Connection
    check_hive = HiveOperator(
        task_id="check_hive_connection",
        hive_cli_conn_id="hive_default",
        hql="""
        SHOW DATABASES;
        """
    )

    # 4️⃣ Check Hive Tables
    check_hive_tables = HiveOperator(
        task_id="check_hive_tables",
        hive_cli_conn_id="hive_default",
        hql="""
        USE log_analytics;
        SHOW TABLES;
        """
    )

    # 5️⃣ Check Spark Master
    check_spark = BashOperator(
        task_id="check_spark_master",
        bash_command="""
        echo "⚡ Checking Spark Master..."
        if docker exec spark-master curl -s http://localhost:8080 > /dev/null 2>&1; then
            echo "✅ Spark Master is accessible"
            docker exec spark-master curl -s http://localhost:8080 | grep -i "spark" | head -5 || echo "Spark UI accessible"
        else
            echo "❌ Spark Master is not accessible"
            exit 1
        fi
        """
    )

    # 6️⃣ Check Kafka
    check_kafka = BashOperator(
        task_id="check_kafka",
        bash_command="""
        echo "📨 Checking Kafka..."
        if docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list > /dev/null 2>&1; then
            echo "✅ Kafka is accessible"
            echo "Topics:"
            docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list || echo "Could not list topics"
        else
            echo "❌ Kafka is not accessible"
            exit 1
        fi
        """
    )

    # 7️⃣ Check YARN ResourceManager
    check_yarn = BashOperator(
        task_id="check_yarn_resourcemanager",
        bash_command="""
        echo "🧵 Checking YARN ResourceManager..."
        if docker exec resourcemanager curl -s http://localhost:8088 > /dev/null 2>&1; then
            echo "✅ YARN ResourceManager is accessible"
        else
            echo "❌ YARN ResourceManager is not accessible"
            exit 1
        fi
        """
    )

    # 8️⃣ Generate Health Report
    generate_report = BashOperator(
        task_id="generate_health_report",
        bash_command="""
        echo "📊 HEALTH CHECK REPORT - $(date)"
        echo "=================================="
        echo ""
        echo "✅ All health checks completed"
        echo "Services checked:"
        echo "  - HDFS NameNode"
        echo "  - Hive"
        echo "  - Spark Master"
        echo "  - Kafka"
        echo "  - YARN ResourceManager"
        echo ""
        echo "Report generated at: $(date)"
        """
    )

    # Task dependencies - run checks in parallel, then generate report
    [check_hdfs, check_hdfs_space, check_hive, check_hive_tables, check_spark, check_kafka, check_yarn] >> generate_report

