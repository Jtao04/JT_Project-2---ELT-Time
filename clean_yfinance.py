import os
# clean_yfinance.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lpad, to_timestamp

spark = (
    SparkSession.builder
    .appName("Project2CleanYfinance")
    .config("spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type", "hadoop")
    .config("spark.sql.catalog.local.warehouse", os.environ.get("WAREHOUSE_PATH", "./warehouse"))
    .getOrCreate()
)

# --- yfinance_info ---
info = spark.read.option("multiline", "true").json("file:///tmp/yfinance_info.json")
info = (
    info
    .withColumn("cik", lpad(col("cik").cast("string"), 10, "0"))
    .withColumn("marketCap", col("marketCap").cast("double"))
    .withColumn("pulled_at", to_timestamp(col("pulled_at")))
)
info.write.format("iceberg").mode("overwrite").saveAsTable("local.db.yfinance_info_clean")
print(f"yfinance_info_clean: wrote {info.count()} rows")

# --- yfinance_prices ---
prices = spark.read.option("multiline", "true").json("file:///tmp/yfinance_prices.json")
prices = (
    prices
    .withColumnRenamed("Date", "date")
    .withColumnRenamed("Open", "open")
    .withColumnRenamed("High", "high")
    .withColumnRenamed("Low", "low")
    .withColumnRenamed("Close", "close")
    .withColumnRenamed("Volume", "volume")
    .withColumnRenamed("Dividends", "dividends")
    .withColumnRenamed("Stock Splits", "stock_splits")
    .withColumn("date", to_timestamp(col("date")))
    .withColumn("open", col("open").cast("double"))
    .withColumn("high", col("high").cast("double"))
    .withColumn("low", col("low").cast("double"))
    .withColumn("close", col("close").cast("double"))
    .withColumn("volume", col("volume").cast("long"))
    .withColumn("dividends", col("dividends").cast("double"))
    .withColumn("stock_splits", col("stock_splits").cast("double"))
)
prices.write.format("iceberg").mode("overwrite").saveAsTable("local.db.yfinance_prices_clean")
print(f"yfinance_prices_clean: wrote {prices.count()} rows")