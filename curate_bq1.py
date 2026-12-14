import os
# curate_bq1.py
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("Project2CurateBQ1")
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
yf_prices = spark.table("local.db.yfinance_prices_clean")

REVENUE_TAGS = ["Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax", "SalesRevenueNet"]
tag_priority_map = F.create_map([F.lit(x) for i, t in enumerate(REVENUE_TAGS) for x in (t, i)])

revenue_facts = (
    edgar
    .filter(
        (F.col("taxonomy") == "us-gaap")
        & (F.col("tag").isin(REVENUE_TAGS))
        & (F.col("unit") == "USD")
        & (F.col("form") == "10-Q")
        & F.col("start").isNotNull()
        & F.col("end").isNotNull()
    )
    .withColumn("duration_days", F.datediff(F.col("end"), F.col("start")))
    .filter((F.col("duration_days") >= 80) & (F.col("duration_days") <= 100))
    .withColumn("tag_priority", tag_priority_map[F.col("tag")])
)

w_tag = Window.partitionBy("cik", "end").orderBy(F.col("tag_priority").asc(), F.col("filed").desc())
revenue_single = (
    revenue_facts
    .withColumn("rn", F.row_number().over(w_tag))
    .filter(F.col("rn") == 1)
    .select("cik", "end", "filed", F.col("val").alias("revenue"), "fy", "fp", "tag")
)

w_growth = Window.partitionBy("cik").orderBy("end")
revenue_growth = (
    revenue_single
    .withColumn("prior_revenue", F.lag("revenue").over(w_growth))
    .withColumn("revenue_growth_pct",
                F.when(F.col("prior_revenue").isNotNull() & (F.col("prior_revenue") != 0),
                       (F.col("revenue") - F.col("prior_revenue")) / F.col("prior_revenue") * 100))
)

revenue_growth_ticker = revenue_growth.join(
    yf_info.select("cik", "ticker"), on="cik", how="inner"
)

price_bounds = yf_prices.select(F.min("date").alias("lo"), F.max("date").alias("hi")).collect()[0]
PRICE_LO, PRICE_HI = price_bounds["lo"], price_bounds["hi"]
print(f"Price data covers {PRICE_LO} to {PRICE_HI}")

pre_filter_count = revenue_growth_ticker.count()
revenue_growth_ticker = revenue_growth_ticker.filter(
    (F.col("filed") >= PRICE_LO) & (F.col("filed") <= F.date_sub(F.lit(PRICE_HI), 28))
)
print(f"Filing-quarters in scope (within price data window, with room for +28d lookahead): "
      f"{revenue_growth_ticker.count()} / {pre_filter_count}")

prices = yf_prices.select(F.col("ticker").alias("p_ticker"),
                           F.col("date").alias("price_date"),
                           F.col("close").alias("close_price"))

# Price at filing: closest trading day on/after filed, within 7 days
filing_candidates = (
    revenue_growth_ticker
    .join(prices, F.col("ticker") == F.col("p_ticker"), "inner")
    .filter(F.col("price_date") >= F.col("filed"))
    .filter(F.datediff(F.col("price_date"), F.col("filed")) <= 7)
)
w_filing = Window.partitionBy("cik", "end").orderBy(F.datediff(F.col("price_date"), F.col("filed")).asc())
price_at_filing = (
    filing_candidates
    .withColumn("rn", F.row_number().over(w_filing))
    .filter(F.col("rn") == 1)
    .select("cik", "end",
            F.col("close_price").alias("price_at_filing"),
            F.col("price_date").alias("price_at_filing_date"))
)

# Price ~4 weeks later: closest trading day to filed+28 days, within +/-7 days
target = revenue_growth_ticker.withColumn("target_date", F.date_add(F.col("filed"), 28))
later_candidates = (
    target
    .join(prices, F.col("ticker") == F.col("p_ticker"), "inner")
    .filter(F.abs(F.datediff(F.col("price_date"), F.col("target_date"))) <= 7)
)
w_later = Window.partitionBy("cik", "end").orderBy(F.abs(F.datediff(F.col("price_date"), F.col("target_date"))).asc())
price_later = (
    later_candidates
    .withColumn("rn", F.row_number().over(w_later))
    .filter(F.col("rn") == 1)
    .select("cik", "end",
            F.col("close_price").alias("price_4wk_later"),
            F.col("price_date").alias("price_4wk_later_date"))
)

curated = (
    revenue_growth_ticker
    .join(price_at_filing, on=["cik", "end"], how="left")
    .join(price_later, on=["cik", "end"], how="left")
    .withColumn("price_change_pct",
                F.when(F.col("price_at_filing").isNotNull() & F.col("price_4wk_later").isNotNull()
                       & (F.col("price_at_filing") != 0),
                       (F.col("price_4wk_later") - F.col("price_at_filing")) / F.col("price_at_filing") * 100))
    .select("cik", "ticker", "fy", "fp", "end", "filed", "tag", "revenue", "prior_revenue",
            "revenue_growth_pct", "price_at_filing_date", "price_at_filing",
            "price_4wk_later_date", "price_4wk_later", "price_change_pct")
)

total_rows = curated.count()
print(f"Total filing-quarters: {total_rows}")
print(f"Missing revenue_growth_pct (no prior quarter): {curated.filter(F.col('revenue_growth_pct').isNull()).count()}")
print(f"Missing price_at_filing: {curated.filter(F.col('price_at_filing').isNull()).count()}")
print(f"Missing price_4wk_later: {curated.filter(F.col('price_4wk_later').isNull()).count()}")

curated.write.format("iceberg").mode("overwrite").saveAsTable("local.db.curated_bq1_revenue_vs_price_change")
print(f"curated_bq1_revenue_vs_price_change: wrote {total_rows} rows")
curated.orderBy("cik", "end").show(30, truncate=False)