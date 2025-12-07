from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, TimestampType
)

# ---------------------------
# Spark session
# ---------------------------
spark = SparkSession.builder \
    .appName("LogAnalytics-Day7-Final-Fixed") \
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ---------------------------
# Define the schema explicitly (matches the output of your enrichment job)
# ---------------------------
schema = StructType([
    StructField("event_timestamp", TimestampType(), True),
    StructField("status_code", IntegerType(), True),
    StructField("service", StringType(), True),
    StructField("message", StringType(), True),
    StructField("log_level", StringType(), True),
    StructField("original_level", StringType(), True),
    StructField("pid", IntegerType(), True),
    StructField("year", IntegerType(), True),
    StructField("month_num", IntegerType(), True),   # matches enrichment
    StructField("day_num", IntegerType(), True),     # matches enrichment
    StructField("processed_at", TimestampType(), True)
])

KAFKA_BOOTSTRAP = "kafka:9092"
ENRICHED_TOPIC = "enriched-logs"
AGG_TOPIC = "aggregated-logs"
HDFS_OUTPUT = "hdfs://namenode:9000/lake/aggregated_metrics"
CHECKPOINT_PATH = "hdfs://namenode:9000/checkpoints/agg-foreachbatch"

# ---------------------------
# Read enriched logs from Kafka
# ---------------------------
raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", ENRICHED_TOPIC) \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()

# ---------------------------
# Parse JSON and derive useful columns
# ---------------------------
parsed = (
    raw_df.select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .withColumnRenamed("event_timestamp", "event_time")
    # If message contains endpoint as second token, use split; otherwise fallback to message itself.
    .withColumn(
        "endpoint",
        when(size(split(col("message"), r"\s+")) > 1, split(col("message"), r"\s+").getItem(1))
        .otherwise(col("message"))
    )
    .withColumn("event_time", col("event_time").cast(TimestampType()))
)

# ---------------------------
# Batch processing function
# ---------------------------
def process_batch(batch_df, batch_id):
    try:
        if batch_df.rdd.isEmpty():
            print(f"[batch {batch_id}] empty — skipping")
            return

        # Cache to avoid re-computation across multiple aggregations
        batch_df = batch_df.cache()

        # Normalize: ensure event_time exists; drop rows without timestamp
        batch_df = batch_df.filter(col("event_time").isNotNull())

        # ---------------------------
        # 1. Errors per minute by service
        # ---------------------------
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

        # ---------------------------
        # 2. Requests per minute by service
        # ---------------------------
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

        # ---------------------------
        # 3. Top 10 endpoints per 5-minute window
        # ---------------------------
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

        # ---------------------------
        # Union all metrics and add "date" partition column
        # ---------------------------
        all_metrics = (
            errors_per_min.unionByName(requests_per_min, allowMissingColumns=True)
            .unionByName(top_endpoints, allowMissingColumns=True)
            .withColumn("date", date_format(col("window_start"), "yyyy-MM-dd"))
        )

        # ---------------------------
        # 1. Write to HDFS (append, partitioned by date)
        # ---------------------------
        all_metrics.write.mode("append").format("json").partitionBy("date").save(HDFS_OUTPUT)

        # ---------------------------
        # 2. Write to Kafka (batch mode)
        # ---------------------------
        kafka_df = all_metrics.select(to_json(struct([col(c) for c in all_metrics.columns])).alias("value"))
        kafka_df.selectExpr("CAST(value AS STRING) AS value") \
            .write \
            .format("kafka") \
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
            .option("topic", AGG_TOPIC) \
            .save()

        # ---------------------------
        # 3. Lightweight logging (avoid heavy .count() or .show() on full dataset)
           # ---------------------------
        summary = all_metrics.groupBy("metric").count().collect()
        print(f"[batch {batch_id}] metrics summary:")
        for row in summary:
            print(f"  - {row['metric']}: {row['count']} rows")

    except Exception as e:
        print(f"[batch {batch_id}] processing failed: {e}")
    finally:
        # unpersist the cached batch_df
        try:
            batch_df.unpersist()
        except Exception:
            pass

# ---------------------------
# Start streaming query
# ---------------------------
query = (
    parsed.writeStream
    .foreachBatch(process_batch)
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="30 seconds")
    .start()
)

print("DAY 7 STREAMING JOB RUNNING – METRICS FLOWING TO Kafka & HDFS")
query.awaitTermination()
