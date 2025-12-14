"""
Spark Batch Aggregation - Daily Batch Processing
=================================================

This script performs daily batch aggregations on log data.
It can read from:
1. Kafka topic 'enriched-logs' (for a specific time window)
2. Hive table 'clean_logs' (for a specific date)

Usage:
    spark-submit --master spark://spark-master:7077 \
                 --deploy-mode client \
                 --jars /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.1.1.jar,/opt/spark/jars/kafka-clients-2.8.0.jar \
                 spark_batch_aggregation.py [YYYY-MM-DD] [source]
    
    source: 'kafka' (default) or 'hive'
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, TimestampType
)
from datetime import datetime, timedelta
import sys

# Configuration
KAFKA_BOOTSTRAP = "kafka:9092"
ENRICHED_TOPIC = "enriched-logs"
AGG_TOPIC = "aggregated-logs"
HDFS_OUTPUT = "hdfs://namenode:9000/lake/aggregated_metrics"
HIVE_DATABASE = "log_analytics"
HIVE_TABLE_CLEAN = "clean_logs"

# Get execution date (default to yesterday)
try:
    execution_date = sys.argv[1] if len(sys.argv) > 1 else None
    source = sys.argv[2] if len(sys.argv) > 2 else "kafka"
    
    if execution_date:
        exec_date = datetime.strptime(execution_date, "%Y-%m-%d")
    else:
        exec_date = datetime.now() - timedelta(days=1)
except:
    exec_date = datetime.now() - timedelta(days=1)
    source = "kafka"

year = exec_date.year
month = exec_date.month
day = exec_date.day
start_time = exec_date.replace(hour=0, minute=0, second=0, microsecond=0)
end_time = start_time + timedelta(days=1)

print("=" * 70)
print("📊 SPARK BATCH AGGREGATION")
print("=" * 70)
print(f"Execution Date: {exec_date.strftime('%Y-%m-%d')}")
print(f"Source: {source}")
print(f"Time Window: {start_time} to {end_time}")
print("=" * 70)

# Create Spark Session
spark = SparkSession.builder \
    .appName("LogAnalytics-BatchAggregation") \
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.1") \
    .config("spark.sql.warehouse.dir", "hdfs://namenode:9000/user/hive/warehouse") \
    .config("hive.metastore.uris", "thrift://hive-metastore:9083") \
    .enableHiveSupport() \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("✅ Spark session created\n")

# Define schema for Kafka messages
schema = StructType([
    StructField("event_timestamp", TimestampType(), True),
    StructField("status_code", IntegerType(), True),
    StructField("service", StringType(), True),
    StructField("message", StringType(), True),
    StructField("log_level", StringType(), True),
    StructField("original_level", StringType(), True),
    StructField("pid", IntegerType(), True),
    StructField("year", IntegerType(), True),
    StructField("month_num", IntegerType(), True),
    StructField("day_num", IntegerType(), True),
    StructField("processed_at", TimestampType(), True)
])

try:
    # Read data based on source
    if source == "hive":
        print(f"📥 Reading from {HIVE_DATABASE}.{HIVE_TABLE_CLEAN}...")
        batch_df = spark.sql(f"""
            SELECT 
                processed_at as event_time,
                CAST(NULL AS INT) as status_code,
                component as service,
                content as message,
                error_category as log_level,
                level as original_level,
                CAST(pid AS INT) as pid,
                year,
                month_part as month_num,
                day as day_num,
                processed_at
            FROM {HIVE_DATABASE}.{HIVE_TABLE_CLEAN}
            WHERE year = {year}
              AND month_part = {month}
              AND day = {day}
        """)
        
        # Convert to timestamp if needed
        batch_df = batch_df.withColumn("event_time", col("processed_at").cast(TimestampType()))
        
    else:  # kafka
        print(f"📥 Reading from Kafka topic '{ENRICHED_TOPIC}'...")
        # Read from Kafka for the specific date
        kafka_df = spark.read \
            .format("kafka") \
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
            .option("subscribe", ENRICHED_TOPIC) \
            .option("startingOffsets", f'{{"{ENRICHED_TOPIC}":{{"0":"{int(start_time.timestamp() * 1000)}"}}}}') \
            .option("endingOffsets", f'{{"{ENRICHED_TOPIC}":{{"0":"{int(end_time.timestamp() * 1000)}"}}}}') \
            .load()
        
        # Parse JSON
        batch_df = (
            kafka_df.select(from_json(col("value").cast("string"), schema).alias("data"))
            .select("data.*")
            .withColumnRenamed("event_timestamp", "event_time")
            .withColumn("event_time", col("event_time").cast(TimestampType()))
        )
    
    # Extract endpoint from message
    batch_df = batch_df.withColumn(
        "endpoint",
        when(size(split(col("message"), r"\s+")) > 1, split(col("message"), r"\s+").getItem(1))
        .otherwise(col("message"))
    )
    
    row_count = batch_df.count()
    print(f"✅ Read {row_count} records\n")
    
    if row_count == 0:
        print("⚠️  No data found for the specified date. Exiting.")
        sys.exit(0)
    
    # Filter valid timestamps
    batch_df = batch_df.filter(col("event_time").isNotNull())
    batch_df = batch_df.cache()
    
    print("🔄 Performing aggregations...")
    
    # 1. Errors per minute by service
    errors_per_min = (
        batch_df
        .filter(col("log_level").isin("ERROR", "CRITICAL"))
        .groupBy(window("event_time", "1 minute").alias("w"), col("service"))
        .count()
        .select(
            col("w.start").alias("window_start"),
            col("w.end").alias("window_end"),
            col("service"),
            lit(None).cast("string").alias("endpoint"),
            col("count").alias("errors"),
            lit(None).cast("long").alias("requests"),
            lit(None).cast("long").alias("hits"),
            lit(None).cast("int").alias("rank"),
            lit("errors_per_minute").alias("metric")
        )
    )
    
    # 2. Requests per minute by service
    requests_per_min = (
        batch_df
        .groupBy(window("event_time", "1 minute").alias("w"), col("service"))
        .count()
        .select(
            col("w.start").alias("window_start"),
            col("w.end").alias("window_end"),
            col("service"),
            lit(None).cast("string").alias("endpoint"),
            lit(None).cast("long").alias("errors"),
            col("count").alias("requests"),
            lit(None).cast("long").alias("hits"),
            lit(None).cast("int").alias("rank"),
            lit("requests_per_service").alias("metric")
        )
    )
    
    # 3. Top 10 endpoints per 5-minute window
    endpoints_agg = (
        batch_df
        .groupBy(window("event_time", "5 minutes").alias("w"), col("endpoint"))
        .count()
        .select(
            col("w.start").alias("window_start"),
            col("w.end").alias("window_end"),
            col("endpoint"),
            col("count").alias("hits")
        )
    )
    
    rank_window = Window.partitionBy("window_start", "window_end").orderBy(desc("hits"))
    
    top_endpoints = (
        endpoints_agg
        .withColumn("rank", row_number().over(rank_window))
        .filter(col("rank") <= 10)
        .select(
            col("window_start"),
            col("window_end"),
            lit(None).cast("string").alias("service"),
            col("endpoint"),
            lit(None).cast("long").alias("errors"),
            lit(None).cast("long").alias("requests"),
            col("hits"),
            col("rank").cast("int"),
            lit("top_endpoints").alias("metric")
        )
    )
    
    # Union all metrics and add date partition
    all_metrics = (
        errors_per_min.unionByName(requests_per_min, allowMissingColumns=True)
        .unionByName(top_endpoints, allowMissingColumns=True)
        .withColumn("date", date_format(col("window_start"), "yyyy-MM-dd"))
        .withColumn("year", year(col("window_start")))
        .withColumn("month", month(col("window_start")))
        .withColumn("day", dayofmonth(col("window_start")))
    )
    
    metrics_count = all_metrics.count()
    print(f"✅ Aggregations completed. Generated {metrics_count} metric records\n")
    
    # Write to HDFS (partitioned by date)
    print(f"💾 Writing to {HDFS_OUTPUT}...")
    all_metrics.write \
        .mode("overwrite") \
        .partitionBy("year", "month", "day") \
        .format("parquet") \
        .save(HDFS_OUTPUT)
    
    print("✅ Data written to HDFS\n")
    
    # Optionally write to Kafka
    if source == "kafka":
        print(f"📨 Writing to Kafka topic '{AGG_TOPIC}'...")
        kafka_df = all_metrics.select(to_json(struct([col(c) for c in all_metrics.columns])).alias("value"))
        kafka_df.selectExpr("CAST(value AS STRING) AS value") \
            .write \
            .format("kafka") \
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
            .option("topic", AGG_TOPIC) \
            .save()
        print("✅ Data written to Kafka\n")
    
    # Refresh Hive table partitions if using Hive
    if source == "hive":
        print("🔄 Refreshing Hive table partitions...")
        spark.sql(f"MSCK REPAIR TABLE {HIVE_DATABASE}.aggregated_metrics")
        print("✅ Partitions refreshed\n")
    
    # Summary
    summary = all_metrics.groupBy("metric").count().collect()
    print("📊 Summary:")
    for row in summary:
        print(f"  - {row['metric']}: {row['count']} rows")
    
    print("\n" + "=" * 70)
    print("✅ BATCH AGGREGATION COMPLETED SUCCESSFULLY")
    print("=" * 70)
    
except Exception as e:
    print(f"❌ ERROR: {str(e)}")
    import traceback
    traceback.print_exc()
    sys.exit(1)
finally:
    try:
        batch_df.unpersist()
    except:
        pass
    spark.stop()

