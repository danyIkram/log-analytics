from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("ReadParquetTest").getOrCreate()

df = spark.read.parquet("hdfs://namenode:9000/lake/enriched_logs/year=2025/month=11/day=29/")
df.show(20)
