# check_date_ranges.py
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("CheckDateRanges")
    .config("spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type", "hadoop")
    .config("spark.sql.catalog.local.warehouse", "./warehouse")
    .getOrCreate()
)

prices = spark.table("local.db.yfinance_prices_clean")
prices.select(F.min("date").alias("earliest_price"), F.max("date").alias("latest_price")).show(truncate=False)

curated = spark.table("local.db.curated_bq1_revenue_vs_price_change")
curated.select(F.min("filed").alias("earliest_filing"), F.max("filed").alias("latest_filing")).show(truncate=False)

# how many filings fall within the price data's range?
price_range = prices.select(F.min("date").alias("lo"), F.max("date").alias("hi")).collect()[0]
in_range = curated.filter((F.col("filed") >= price_range["lo"]) & (F.col("filed") <= price_range["hi"]))
print(f"Filings within price data's date range: {in_range.count()} / {curated.count()}")