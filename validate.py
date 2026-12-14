import os
# validate.py
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Project2Validate")
    .config("spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type", "hadoop")
    .config("spark.sql.catalog.local.warehouse", os.environ.get("WAREHOUSE_PATH", "./warehouse"))
    .getOrCreate()
)

print("=" * 70)
print("ROW COUNTS: CLEAN LAYER (compare to your Step 2/3 baselines)")
print("=" * 70)
clean_tables = ["sub_clean", "num_clean", "tag_clean", "pre_clean",
                "edgar_facts_clean", "yfinance_info_clean", "yfinance_prices_clean"]
for t in clean_tables:
    print(f"{t}: {spark.table(f'local.db.{t}').count()} rows")

print()
print("=" * 70)
print("ROW COUNTS: CURATED LAYER")
print("=" * 70)
curated_tables = ["curated_bq1_revenue_vs_price_change", "curated_bq2_fundamentals_vs_marketcap"]
for t in curated_tables:
    print(f"{t}: {spark.table(f'local.db.{t}').count()} rows")

print()
print("=" * 70)
print("JOIN KEY NULL + UNIQUENESS CHECKS (curated tables)")
print("=" * 70)

bq2 = spark.table("local.db.curated_bq2_fundamentals_vs_marketcap")
print(f"bq2 cik nulls: {bq2.filter(F.col('cik').isNull()).count()}")
print(f"bq2 cik unique: {bq2.select('cik').distinct().count()} / {bq2.count()} total rows")

bq1 = spark.table("local.db.curated_bq1_revenue_vs_price_change")
print(f"bq1 cik nulls: {bq1.filter(F.col('cik').isNull()).count()}")
print(f"bq1 (cik,end) unique: {bq1.select('cik','end').distinct().count()} / {bq1.count()} total rows")
