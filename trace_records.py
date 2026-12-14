# trace_records.py
# Step 6 deliverable: by-hand trace of 3 records from source -> clean -> curated

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Project2Trace")
    .config("spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type", "hadoop")
    .config("spark.sql.catalog.local.warehouse", os.environ.get("WAREHOUSE_PATH", "./warehouse"))
    .getOrCreate()
)

bq2 = spark.table("local.db.curated_bq2_fundamentals_vs_marketcap")
bq1 = spark.table("local.db.curated_bq1_revenue_vs_price_change")
edgar_facts = spark.table("local.db.edgar_facts_clean")
yfinance_info = spark.table("local.db.yfinance_info_clean")

# Pick 3 sample CIKs present in curated_bq2 (deterministic, so it's reproducible)
sample_ciks = [row["cik"] for row in bq2.select("cik").orderBy("cik").limit(3).collect()]

print(f"Tracing 3 sample CIKs through the pipeline: {sample_ciks}\n")

for cik in sample_ciks:
    print("=" * 80)
    print(f"CIK: {cik}")
    print("=" * 80)

    print("\n--- 1) edgar_facts_clean (one 'Assets' fact for this CIK) ---")
    fact_row = (
        edgar_facts
        .filter((F.col("cik") == cik) & (F.col("tag") == "Assets"))
        .orderBy(F.col("end").desc())
        .limit(1)
    )
    fact_row.show(truncate=False)

    print("\n--- 2) yfinance_info_clean (company info row) ---")
    yfinance_info.filter(F.col("cik") == cik).show(truncate=False)

    print("\n--- 3) curated_bq2_fundamentals_vs_marketcap (curated row) ---")
    bq2.filter(F.col("cik") == cik).show(truncate=False)

    print("\n--- 4) curated_bq1_revenue_vs_price_change (latest row, if present) ---")
    bq1_rows = bq1.filter(F.col("cik") == cik).orderBy(F.col("end").desc())
    if bq1_rows.count() == 0:
        print("(no bq1 rows for this CIK -- may be outside the yfinance price date range)")
    else:
        bq1_rows.limit(1).show(truncate=False)

    print()

print("=== Trace complete ===")
spark.stop()
