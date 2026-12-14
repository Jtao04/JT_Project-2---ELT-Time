import os
# curate_bq2.py
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("Project2CurateBQ2")
    .config("spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type", "hadoop")
    .config("spark.sql.catalog.local.warehouse", os.environ.get("WAREHOUSE_PATH", "./warehouse"))
    .getOrCreate()
)

edgar = spark.table("local.db.edgar_facts_clean")
yf_info = spark.table("local.db.yfinance_info_clean")

TARGET_TAGS = ["Assets", "Liabilities", "NetIncomeLoss"]

facts = edgar.filter(
    (F.col("taxonomy") == "us-gaap")
    & (F.col("tag").isin(TARGET_TAGS))
    & (F.col("unit") == "USD")
    & (F.col("form") == "10-K")
)

w = Window.partitionBy("cik", "tag").orderBy(F.col("end").desc(), F.col("filed").desc())
latest = (
    facts
    .withColumn("rn", F.row_number().over(w))
    .filter(F.col("rn") == 1)
    .select("cik", "tag", "val")
)

pivoted = (
    latest.groupBy("cik")
    .pivot("tag", TARGET_TAGS)
    .agg(F.first("val"))
    .withColumnRenamed("Assets", "total_assets")
    .withColumnRenamed("Liabilities", "total_liabilities")
    .withColumnRenamed("NetIncomeLoss", "net_income")
)

curated = pivoted.join(
    yf_info.select("cik", "ticker", "longName", "sector", "industry", "marketCap"),
    on="cik", how="inner"
)

# --- document join misses ---
edgar_ciks = edgar.select("cik").distinct()
yf_ciks = yf_info.select("cik").distinct()
missing_in_yf = edgar_ciks.join(yf_ciks, on="cik", how="left_anti")
missing_in_edgar = yf_ciks.join(edgar_ciks, on="cik", how="left_anti")
print(f"CIKs in EDGAR missing from yfinance_info: {missing_in_yf.count()}")
print(f"CIKs in yfinance_info missing from EDGAR: {missing_in_edgar.count()}")

missing_fundamentals = pivoted.filter(
    F.col("total_assets").isNull() | F.col("total_liabilities").isNull() | F.col("net_income").isNull()
)
print(f"Companies missing at least one fundamental metric: {missing_fundamentals.count()}")

curated.write.format("iceberg").mode("overwrite").saveAsTable("local.db.curated_bq2_fundamentals_vs_marketcap")
print(f"curated_bq2_fundamentals_vs_marketcap: wrote {curated.count()} rows")
curated.show(50, truncate=False)