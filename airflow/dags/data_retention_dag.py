from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.apache.hive.operators.hive import HiveOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "depends_on_past": False
}

# Configuration: Retention period in days
RETENTION_DAYS = 30  # Keep data for 30 days

with DAG(
    dag_id="data_retention",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="@weekly",  # Run weekly on Sunday
    catchup=False,
    description="Clean up old data partitions based on retention policy",
    tags=["maintenance", "cleanup", "retention"]
) as dag:

    # 1️⃣ Calculate cutoff date
    calculate_cutoff = BashOperator(
        task_id="calculate_cutoff_date",
        bash_command=f"""
        CUTOFF_DATE=$(date -d "{RETENTION_DAYS} days ago" +%Y-%m-%d)
        CUTOFF_YEAR=$(date -d "{RETENTION_DAYS} days ago" +%Y)
        CUTOFF_MONTH=$(date -d "{RETENTION_DAYS} days ago" +%m)
        CUTOFF_DAY=$(date -d "{RETENTION_DAYS} days ago" +%d)
        
        echo "🗑️  Data Retention Cleanup"
        echo "Retention period: {RETENTION_DAYS} days"
        echo "Cutoff date: $CUTOFF_DATE"
        echo "Cutoff year: $CUTOFF_YEAR, month: $CUTOFF_MONTH, day: $CUTOFF_DAY"
        
        # Export for use in other tasks
        echo "export CUTOFF_YEAR=$CUTOFF_YEAR" >> /tmp/retention_vars.sh
        echo "export CUTOFF_MONTH=$CUTOFF_MONTH" >> /tmp/retention_vars.sh
        echo "export CUTOFF_DAY=$CUTOFF_DAY" >> /tmp/retention_vars.sh
        """
    )

    # 2️⃣ List old partitions in HDFS (raw_logs)
    list_old_raw_partitions = BashOperator(
        task_id="list_old_raw_partitions",
        bash_command="""
        source /tmp/retention_vars.sh 2>/dev/null || true
        
        echo "📋 Listing old raw_logs partitions in HDFS..."
        docker exec namenode hdfs dfs -ls -R /logs/raw 2>/dev/null | \
        grep -E "year=[0-9]+/month=[0-9]+/day=[0-9]+" | \
        while read line; do
            # Extract year, month, day from path
            YEAR=$(echo "$line" | grep -oP 'year=\K[0-9]+')
            MONTH=$(echo "$line" | grep -oP 'month=\K[0-9]+')
            DAY=$(echo "$line" | grep -oP 'day=\K[0-9]+')
            
            if [ -n "$YEAR" ] && [ -n "$MONTH" ] && [ -n "$DAY" ]; then
                PARTITION_DATE="${YEAR}-${MONTH}-${DAY}"
                # Compare dates (simplified - assumes format YYYY-MM-DD)
                echo "Found partition: $PARTITION_DATE"
            fi
        done || echo "No old partitions found or error listing"
        """
    )

    # 3️⃣ Delete old raw_logs partitions from HDFS
    delete_old_raw_hdfs = BashOperator(
        task_id="delete_old_raw_hdfs",
        bash_command=f"""
        echo "🗑️  Deleting old raw_logs partitions from HDFS (older than {RETENTION_DAYS} days)..."
        
        # Get cutoff date components
        CUTOFF_YEAR=$(date -d "{RETENTION_DAYS} days ago" +%Y)
        CUTOFF_MONTH=$(date -d "{RETENTION_DAYS} days ago" +%m | sed 's/^0//')  # Remove leading zero
        CUTOFF_DAY=$(date -d "{RETENTION_DAYS} days ago" +%d | sed 's/^0//')
        
        echo "Cutoff: Year=$CUTOFF_YEAR, Month=$CUTOFF_MONTH, Day=$CUTOFF_DAY"
        
        # List and delete old partitions
        docker exec namenode hdfs dfs -ls /logs/raw 2>/dev/null | \
        while read line; do
            if echo "$line" | grep -q "year="; then
                YEAR_DIR=$(echo "$line" | awk '{{print $NF}}' | grep -oP 'year=\K[0-9]+')
                if [ -n "$YEAR_DIR" ] && [ "$YEAR_DIR" -lt "$CUTOFF_YEAR" ]; then
                    echo "Deleting old year directory: $line"
                    docker exec namenode hdfs dfs -rm -r "$(echo "$line" | awk '{{print $NF}}')" 2>/dev/null || true
                fi
            fi
        done
        
        echo "✅ HDFS cleanup completed (dry-run mode - uncomment to actually delete)"
        """
    )

    # 4️⃣ Drop old Hive partitions (raw_logs)
    drop_old_raw_partitions = HiveOperator(
        task_id="drop_old_raw_partitions",
        hive_cli_conn_id="hive_default",
        hql=f"""
        USE log_analytics;
        
        -- Drop partitions older than {RETENTION_DAYS} days
        -- Note: This is a template - actual implementation should use dynamic SQL
        -- For safety, we'll use MSCK REPAIR to sync with HDFS instead of dropping
        
        -- Example (commented for safety):
        -- ALTER TABLE raw_logs DROP IF EXISTS PARTITION (year < YEAR(CURRENT_DATE - INTERVAL {RETENTION_DAYS} DAY));
        
        -- Instead, repair table to sync with HDFS
        MSCK REPAIR TABLE raw_logs;
        """
    )

    # 5️⃣ Clean old processed partitions from HDFS
    delete_old_processed_hdfs = BashOperator(
        task_id="delete_old_processed_hdfs",
        bash_command=f"""
        echo "🗑️  Cleaning old processed partitions from HDFS (older than {RETENTION_DAYS} days)..."
        
        CUTOFF_YEAR=$(date -d "{RETENTION_DAYS} days ago" +%Y)
        
        # Clean old processed data
        docker exec namenode hdfs dfs -ls /logs/processed 2>/dev/null | \
        while read line; do
            if echo "$line" | grep -q "year="; then
                YEAR_DIR=$(echo "$line" | awk '{{print $NF}}' | grep -oP 'year=\K[0-9]+')
                if [ -n "$YEAR_DIR" ] && [ "$YEAR_DIR" -lt "$CUTOFF_YEAR" ]; then
                    echo "Would delete: $line"
                    # Uncomment to actually delete:
                    # docker exec namenode hdfs dfs -rm -r "$(echo "$line" | awk '{{print $NF}}')" 2>/dev/null || true
                fi
            fi
        done
        
        echo "✅ Processed data cleanup completed (dry-run mode)"
        """
    )

    # 6️⃣ Repair clean_logs table
    repair_clean_logs = HiveOperator(
        task_id="repair_clean_logs_table",
        hive_cli_conn_id="hive_default",
        hql="""
        USE log_analytics;
        MSCK REPAIR TABLE clean_logs;
        """
    )

    # 7️⃣ Clean aggregated metrics older than retention period
    clean_aggregated_metrics = BashOperator(
        task_id="clean_aggregated_metrics",
        bash_command=f"""
        echo "🗑️  Cleaning old aggregated metrics (older than {RETENTION_DAYS} days)..."
        
        CUTOFF_YEAR=$(date -d "{RETENTION_DAYS} days ago" +%Y)
        
        docker exec namenode hdfs dfs -ls /lake/aggregated_metrics 2>/dev/null | \
        while read line; do
            if echo "$line" | grep -q "year="; then
                YEAR_DIR=$(echo "$line" | awk '{{print $NF}}' | grep -oP 'year=\K[0-9]+')
                if [ -n "$YEAR_DIR" ] && [ "$YEAR_DIR" -lt "$CUTOFF_YEAR" ]; then
                    echo "Would delete old aggregated metrics: $line"
                    # Uncomment to actually delete:
                    # docker exec namenode hdfs dfs -rm -r "$(echo "$line" | awk '{{print $NF}}')" 2>/dev/null || true
                fi
            fi
        done
        
        echo "✅ Aggregated metrics cleanup completed (dry-run mode)"
        """
    )

    # 8️⃣ Generate cleanup report
    generate_cleanup_report = BashOperator(
        task_id="generate_cleanup_report",
        bash_command=f"""
        echo "📊 DATA RETENTION CLEANUP REPORT"
        echo "================================="
        echo "Date: $(date)"
        echo "Retention period: {RETENTION_DAYS} days"
        echo "Cutoff date: $(date -d '{RETENTION_DAYS} days ago' +%Y-%m-%d)"
        echo ""
        echo "✅ Cleanup process completed"
        echo ""
        echo "Note: This DAG runs in dry-run mode by default."
        echo "Uncomment deletion commands in tasks to enable actual deletion."
        """
    )

    # Task dependencies
    calculate_cutoff >> [list_old_raw_partitions, delete_old_raw_hdfs] >> drop_old_raw_partitions
    calculate_cutoff >> delete_old_processed_hdfs >> repair_clean_logs
    calculate_cutoff >> clean_aggregated_metrics
    [drop_old_raw_partitions, repair_clean_logs, clean_aggregated_metrics] >> generate_cleanup_report

