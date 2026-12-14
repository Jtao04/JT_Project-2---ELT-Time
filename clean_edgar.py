import os
# clean_edgar.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, lpad

spark = (
    SparkSession.builder
    .appName("Project2CleanEdgar")
    .config("spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type", "hadoop")
    .config("spark.sql.catalog.local.warehouse", os.environ.get("WAREHOUSE_PATH", "./warehouse"))
    .getOrCreate()
)

df = spark.read.option("header", "true").csv("file:///tmp/edgar_facts_flat.csv")

df = (
    df
    .withColumn("cik", lpad(col("cik"), 10, "0"))
    .withColumn("val", col("val").cast("double"))
    .withColumn("fy", col("fy").cast("double").cast("int"))
    .withColumn("start", to_date(col("start"), "yyyy-MM-dd"))
    .withColumn("end", to_date(col("end"), "yyyy-MM-dd"))
    .withColumn("filed", to_date(col("filed"), "yyyy-MM-dd"))
)

df.write.format("iceberg").mode("overwrite").saveAsTable("local.db.edgar_facts_clean")
print(f"edgar_facts_clean: wrote {df.count()} rows")