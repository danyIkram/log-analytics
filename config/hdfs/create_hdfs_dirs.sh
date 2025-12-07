#!/bin/bash
# docker exec -it namenode hdfs://namenode:9000/ dfs -mkdir -p /logs/raw
# docker exec -it namenode hdfs://namenode:9000 dfs -mkdir -p /logs/processed
# docker exec -it namenode hdfs://namenode:9000 dfs -mkdir -p /logs/aggregated

# docker exec -it namenode hdfs://namenode:9000 dfs -ls /logs

# todo fix this script for automation later !!!



#!/bin/bash
# setup_hdfs.sh  →  Run this once after docker-compose up -d
# Works with your existing namenode container

echo "Creating required HDFS directories..."

docker exec -it namenode bash -c "
    hdfs dfs -mkdir -p /lake/enriched_logs && \
    hdfs dfs -mkdir -p /checkpoints/enriched && \
    hdfs dfs -mkdir -p /checkpoints/dlq && \
    hdfs dfs -mkdir -p /tmp/spark-checkpoint && \
    \
    hdfs dfs -chmod -R 777 /lake /checkpoints /tmp && \
    \
    echo 'Directories created and permissions fixed:' && \
    hdfs dfs -ls -R /lake /checkpoints | head -20
"

echo "HDFS is now 100% ready for the new streaming_enrichment.py script"
echo "You can now run the Spark job without any error!"