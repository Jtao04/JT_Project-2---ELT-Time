# spark_test.py
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Project2Test")
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.4.1")
    .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:4566")
    .config("spark.hadoop.fs.s3a.access.key", "test")
    .config("spark.hadoop.fs.s3a.secret.key", "test")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

df = spark.read.option("header", "true").csv("s3a://project2-raw/raw/sec/2026-12-12/sub.csv")
print("Row count:", df.count())
df.printSchema()
df.show(5)
