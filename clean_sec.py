import os
# clean_sec.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, lpad, regexp_replace

spark = (
    SparkSession.builder
    .appName("Project2CleanSEC")
    .config("spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1")
    .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:4566")
    .config("spark.hadoop.fs.s3a.access.key", "test")
    .config("spark.hadoop.fs.s3a.secret.key", "test")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.change.detection.mode", "none")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type", "hadoop")
    .config("spark.sql.catalog.local.warehouse", os.environ.get("WAREHOUSE_PATH", "./warehouse"))
    .getOrCreate()
)

RAW_PATH = "file:///tmp"

def clean_date_str(column):
    # strips a trailing ".0" artifact left over from pandas' float-upcasting of columns with nulls
    return regexp_replace(col(column).cast("string"), r"\.0$", "")

def clean_sub():
    df = spark.read.option("header", "true").csv(f"{RAW_PATH}/sub.csv")
    df = (
        df
        .withColumn("cik", lpad(col("cik"), 10, "0"))
        .withColumn("sic", col("sic").cast("double").cast("int"))
        .withColumn("fy", col("fy").cast("double").cast("int"))
        .withColumn("period", to_date(clean_date_str("period"), "yyyyMMdd"))
        .withColumn("filed", to_date(clean_date_str("filed"), "yyyyMMdd"))
        .withColumn("changed", to_date(clean_date_str("changed"), "yyyyMMdd"))
        .withColumn("wksi", col("wksi").cast("double").cast("boolean"))
        .withColumn("detail", col("detail").cast("double").cast("boolean"))
        .withColumn("prevrpt", col("prevrpt").cast("double").cast("boolean"))
        .withColumn("nciks", col("nciks").cast("double").cast("int"))
    )
    df.write.format("iceberg").mode("overwrite").saveAsTable("local.db.sub_clean")
    print(f"sub_clean: wrote {df.count()} rows")

def clean_num():
    df = spark.read.option("header", "true").csv(f"{RAW_PATH}/num.csv")
    df = (
        df
        .withColumn("value", col("value").cast("double"))
        .withColumn("ddate", to_date(clean_date_str("ddate"), "yyyyMMdd"))
        .withColumn("qtrs", col("qtrs").cast("double").cast("int"))
    )
    df.write.format("iceberg").mode("overwrite").saveAsTable("local.db.num_clean")
    print(f"num_clean: wrote {df.count()} rows")

def clean_tag():
    df = spark.read.option("header", "true").csv(f"{RAW_PATH}/tag.csv")
    df = df.withColumn("datatype", col("datatype").cast("string"))
    df.write.format("iceberg").mode("overwrite").saveAsTable("local.db.tag_clean")
    print(f"tag_clean: wrote {df.count()} rows")

def clean_pre():
    df = spark.read.option("header", "true").csv(f"{RAW_PATH}/pre.csv")
    df = (
        df
        .withColumn("line", col("line").cast("int"))
        .withColumn("report", col("report").cast("int"))
    )
    df.write.format("iceberg").mode("overwrite").saveAsTable("local.db.pre_clean")
    print(f"pre_clean: wrote {df.count()} rows")

if __name__ == "__main__":
    clean_sub()
    clean_num()
    clean_tag()
    clean_pre()
