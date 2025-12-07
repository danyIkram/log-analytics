from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("LogAnalytics-Enrichment") \
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

KAFKA_BROKER = "kafka:9092"
RAW_TOPIC = "raw-logs"
ENRICHED_TOPIC = "enriched-logs"

# ============================================================
# 1. READ STREAM FROM KAFKA
# ============================================================

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", RAW_TOPIC) \
    .option("startingOffsets", "earliest") \
    .load() \
    .selectExpr("CAST(value AS STRING) AS log_line")

# ============================================================
# 2. PARSE YOUR REAL LOG FORMAT
# Example raw log:
# 1 Mar 19 21:50:23 ERROR cupsd 37795 Message E54 CleanedMessage
# ============================================================

parsed = df.withColumn("cols", split(col("log_line"), r"\s+")) \
    .withColumn("month", col("cols").getItem(1)) \
    .withColumn("day", col("cols").getItem(2).cast("int")) \
    .withColumn("time", col("cols").getItem(3)) \
    .withColumn("original_level", col("cols").getItem(4)) \
    .withColumn("service", col("cols").getItem(5)) \
    .withColumn("pid", col("cols").getItem(6)) \
    .withColumn("message", col("cols").getItem(7)) \
    .withColumn(
        "timestamp_str",
        concat(col("month"), lit(" "), col("day"), lit(" "), col("time"))
    ) \
    .withColumn("event_timestamp", to_timestamp(col("timestamp_str"), "MMM dd HH:mm:ss"))

# ============================================================
# 3. STATUS CODE (because your logs DO NOT HAVE HTTP codes)
# ============================================================

parsed = parsed.withColumn(
    "status_code",
    when(col("original_level") == "INFO", 200)
    .when(col("original_level") == "DEBUG", 100)
    .when(col("original_level") == "WARN", 400)
    .when(col("original_level") == "ERROR", 500)
    .otherwise(0)
)

# ============================================================
# 4. KEEP ONLY VALID ROWS
# ============================================================

valid = parsed.filter(col("event_timestamp").isNotNull())

# ============================================================
# 5. ENRICH FURTHER
# ============================================================

enriched = valid \
    .withColumn("log_level",
        when(col("status_code").between(200, 299), "INFO")
        .when(col("status_code").between(300, 399), "WARN")
        .when(col("status_code").between(400, 499), "ERROR")
        .when(col("status_code").between(500, 599), "CRITICAL")
        .otherwise("UNKNOWN")
    ) \
    .withColumn("year", year(current_date())) \
    .withColumn("month_num", month(current_date())) \
    .withColumn("day_num", dayofmonth(current_date())) \
    .withColumn("processed_at", current_timestamp()) \
    .select(
        "event_timestamp", "status_code", "service", "message",
        "log_level", "original_level", "pid",
        "year", "month_num", "day_num", "processed_at"
    )

# ============================================================
# 6. SINKS — CONSOLE + KAFKA
# ============================================================

# Console output (so you SEE real data)
enriched.writeStream \
    .format("console") \
    .option("truncate", False) \
    .trigger(processingTime="10 seconds") \
    .start()

# Kafka output
enriched.selectExpr("to_json(struct(*)) AS value") \
    .writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("topic", ENRICHED_TOPIC) \
    .option("checkpointLocation", "/tmp/checkpoint-enriched") \
    .start()

print("🔥 ENRICHMENT JOB STARTED — Data flowing to enriched-logs")
spark.streams.awaitAnyTermination()
