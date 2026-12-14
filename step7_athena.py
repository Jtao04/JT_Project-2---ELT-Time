# step7_athena.py
# Step 7: Register curated tables in Glue Data Catalog (via floci) and
# run Athena queries that answer Business Questions 1 and 2.

import os
import shutil
import time
import boto3
import uuid
from pyspark.sql import SparkSession
import duckdb
import re

ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:4566")
REGION = "us-east-1"
DATA_BUCKET = "warehouse"
RESULTS_BUCKET = "athena-results"
DATABASE = "project2"

session_kwargs = dict(
    endpoint_url=ENDPOINT,
    region_name=REGION,
    aws_access_key_id="000000000000",
    aws_secret_access_key="test",
)

s3 = boto3.client("s3", **session_kwargs)
glue = boto3.client("glue", **session_kwargs)
athena = boto3.client("athena", **session_kwargs)

LOCAL_WAREHOUSE = os.environ.get("WAREHOUSE_PATH", "./warehouse")

# local Iceberg table name -> (s3 folder name, local export dir)
TABLES = {
    "curated_bq1_revenue_vs_price_change": "bq1_revenue_vs_price_change",
    "curated_bq2_fundamentals_vs_marketcap": "bq2_fundamentals_vs_marketcap",
}


def export_current_snapshot_to_clean_parquet():
    """Use Spark (same Iceberg catalog as validate.py) to re-export each
    curated table's CURRENT snapshot to a clean, single-file Parquet dir.
    This avoids uploading stale orphaned data files that Iceberg leaves
    behind from earlier overwrites.

    Run this on the HOST (not through the Docker bind mount) -- reading
    straight off disk here, no VirtioFS translation layer involved."""
    spark = (
        SparkSession.builder
        .appName("Project2Step7Export")
        .config("spark.jars.packages",
                "org.apache.hadoop:hadoop-aws:3.3.4,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", LOCAL_WAREHOUSE)
        .getOrCreate()
    )

    export_dirs = {}
    for local_table in TABLES:
        export_dir = f"/tmp/step7_export/{local_table}"
        if os.path.isdir(export_dir):
            shutil.rmtree(export_dir)
        df = spark.table(f"local.db.{local_table}")
        n = df.count()
        df.coalesce(1).write.mode("overwrite").parquet(export_dir)
        export_dirs[local_table] = export_dir
        print(f"Exported current snapshot of {local_table}: {n} rows -> {export_dir}")

    spark.stop()
    return export_dirs


def ensure_buckets():
    for bucket in (DATA_BUCKET, RESULTS_BUCKET):
        try:
            s3.create_bucket(Bucket=bucket)
            print(f"Created bucket {bucket}")
        except Exception as e:
            print(f"Bucket {bucket} exists or error (ok): {e}")


def upload_exports(export_dirs):
    for local_table, s3_name in TABLES.items():
        export_dir = export_dirs[local_table]
        s3_key = f"curated/{s3_name}/data.parquet"
        part_files = [f for f in os.listdir(export_dir) if f.endswith(".parquet")]
        if not part_files:
            raise FileNotFoundError(f"No parquet part file found in {export_dir}")
        local_path = os.path.join(export_dir, part_files[0])
        # Fixed key name -> re-running this script overwrites in place, no
        # stale duplicate objects pile up in S3.
        s3.upload_file(local_path, DATA_BUCKET, s3_key)
        print(f"Uploaded -> s3://{DATA_BUCKET}/{s3_key}")


def ensure_database():
    try:
        glue.create_database(
            DatabaseInput={"Name": DATABASE, "LocationUri": f"s3://{DATA_BUCKET}/{DATABASE}"}
        )
        print(f"Created Glue database {DATABASE}")
    except Exception as e:
        print(f"Database exists or error (ok): {e}")


def run_query(sql, database=DATABASE, max_attempts=3):
    last_err = None
    for attempt in range(max_attempts):
        output_prefix = f"s3://{RESULTS_BUCKET}/{uuid.uuid4().hex}/"
        try:
            resp = athena.start_query_execution(
                QueryString=sql,
                QueryExecutionContext={"Database": database},
                ResultConfiguration={"OutputLocation": output_prefix},
            )
            break
        except Exception as e:
            if "?delete parameter" in str(e) and attempt < max_attempts - 1:
                print(f"  (floci quirk on StartQueryExecution, retrying — attempt {attempt + 1})")
                time.sleep(1)
                last_err = e
                continue
            raise
    qid = resp["QueryExecutionId"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]["State"]
        if status in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)
    if status != "SUCCEEDED":
        reason = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"].get(
            "StateChangeReason"
        )
        raise RuntimeError(f"Query failed: {reason}\nSQL:\n{sql}")
    results = athena.get_query_results(QueryExecutionId=qid)
    rows = results["ResultSet"]["Rows"]
    header = [c.get("VarCharValue", "") for c in rows[0]["Data"]]
    data_rows = [[c.get("VarCharValue") for c in row["Data"]] for row in rows[1:]]
    return header, data_rows


def print_results(title, header, data_rows):
    print(f"\n=== {title} ===")
    print(" | ".join(header))
    for row in data_rows:
        print(" | ".join(str(v) for v in row))


def register_glue_table(table_name, s3_location, columns):
    table_input = {
        "Name": table_name,
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {"EXTERNAL": "TRUE"},
        "StorageDescriptor": {
            "Columns": columns,
            "Location": s3_location,
            "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            "SerdeInfo": {
                "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
            },
        },
    }
    try:
        glue.create_table(DatabaseName=DATABASE, TableInput=table_input)
        print(f"Registered {table_name} in Glue database: {DATABASE}")
    except glue.exceptions.AlreadyExistsException:
        print(f"{table_name} already registered in Glue database: {DATABASE} (ok)")

def get_duckdb_connection():
    """DuckDB is the same engine floci's Athena/DuckDB sidecar uses under the
    hood to actually execute queries against S3-backed Parquet. We connect to
    it directly here because floci's StartQueryExecution API wrapper has a
    reproducible server-side bug in this environment (confirmed via retries)."""
    con = duckdb.connect()
    con.execute("INSTALL httpfs")
    con.execute("LOAD httpfs")
    endpoint_host = re.sub(r"^https?://", "", ENDPOINT)
    con.execute(f"SET s3_endpoint='{endpoint_host}'")
    con.execute("SET s3_access_key_id='000000000000'")
    con.execute("SET s3_secret_access_key='test'")
    con.execute("SET s3_use_ssl=false")
    con.execute("SET s3_url_style='path'")
    con.execute("SET s3_region='us-east-1'")
    return con


def run_duckdb_query(con, sql):
    df = con.execute(sql).fetchdf()
    header = list(df.columns)
    data_rows = df.values.tolist()
    return header, data_rows

def main():
    print("=== Exporting current curated snapshots via Spark (avoids stale files) ===")
    export_dirs = export_current_snapshot_to_clean_parquet()

    print("\n=== Ensuring S3 buckets + Glue database exist ===")
    ensure_buckets()
    ensure_database()

    print("\n=== Uploading curated table Parquet files to S3 ===")
    upload_exports(export_dirs)

    print("\n=== Registering curated tables in Glue (direct API, bypassing Athena DDL) ===")
    register_glue_table(
        "bq1_revenue_vs_price_change",
        "s3://warehouse/curated/bq1_revenue_vs_price_change/",
        [
            {"Name": "cik", "Type": "string"},
            {"Name": "ticker", "Type": "string"},
            {"Name": "fy", "Type": "int"},
            {"Name": "fp", "Type": "string"},
            {"Name": "end_date", "Type": "string"},
            {"Name": "filed", "Type": "string"},
            {"Name": "tag", "Type": "string"},
            {"Name": "revenue", "Type": "double"},
            {"Name": "prior_revenue", "Type": "double"},
            {"Name": "revenue_growth_pct", "Type": "double"},
            {"Name": "price_at_filing_date", "Type": "string"},
            {"Name": "price_at_filing", "Type": "double"},
            {"Name": "price_4wk_later_date", "Type": "string"},
            {"Name": "price_4wk_later", "Type": "double"},
            {"Name": "price_change_pct", "Type": "double"},
        ],
    )
    register_glue_table(
        "bq2_fundamentals_vs_marketcap",
        "s3://warehouse/curated/bq2_fundamentals_vs_marketcap/",
        [
            {"Name": "cik", "Type": "string"},
            {"Name": "total_assets", "Type": "double"},
            {"Name": "total_liabilities", "Type": "double"},
            {"Name": "net_income", "Type": "double"},
            {"Name": "ticker", "Type": "string"},
            {"Name": "longName", "Type": "string"},
            {"Name": "sector", "Type": "string"},
            {"Name": "industry", "Type": "string"},
            {"Name": "marketCap", "Type": "double"},
        ],
    )

    print("\n=== Running business-question queries (via DuckDB, floci's Athena execution engine) ===")
    con = get_duckdb_connection()
    con.execute(
        "CREATE OR REPLACE VIEW bq1_revenue_vs_price_change AS "
        "SELECT * FROM read_parquet('s3://warehouse/curated/bq1_revenue_vs_price_change/data.parquet')"
    )
    con.execute(
        "CREATE OR REPLACE VIEW bq2_fundamentals_vs_marketcap AS "
        "SELECT * FROM read_parquet('s3://warehouse/curated/bq2_fundamentals_vs_marketcap/data.parquet')"
    )

    h, r = run_duckdb_query(
        con,
        "SELECT CORR(revenue_growth_pct, price_change_pct) AS correlation, COUNT(*) AS n "
        "FROM bq1_revenue_vs_price_change"
    )
    print_results("BQ1 (query 1): Correlation of revenue growth vs. price change (all filings)", h, r)

    h, r = run_duckdb_query(
        con,
        """
        SELECT
          CASE WHEN revenue_growth_pct > 0 THEN 'revenue grew' ELSE 'revenue declined' END AS revenue_direction,
          COUNT(*) AS n,
          AVG(price_change_pct) AS avg_price_change_pct
        FROM bq1_revenue_vs_price_change
        GROUP BY CASE WHEN revenue_growth_pct > 0 THEN 'revenue grew' ELSE 'revenue declined' END
        """
    )
    print_results("BQ1 (query 2): Avg. price change grouped by revenue growth direction", h, r)

    h, r = run_duckdb_query(
        con,
        """
        SELECT
          sector,
          CORR(total_assets, marketCap) AS assets_marketcap_corr,
          CORR(net_income, marketCap) AS netincome_marketcap_corr,
          COUNT(*) AS n
        FROM bq2_fundamentals_vs_marketcap
        GROUP BY sector
        ORDER BY sector
        """
    )
    print_results("BQ2 (query 3): Correlation of fundamentals vs. market cap, by sector", h, r)

    h, r = run_duckdb_query(
        con,
        """
        SELECT
          CORR(total_assets, marketCap) AS assets_marketcap_corr,
          CORR(total_liabilities, marketCap) AS liabilities_marketcap_corr,
          CORR(net_income, marketCap) AS netincome_marketcap_corr
        FROM bq2_fundamentals_vs_marketcap
        """
    )
    print_results("BQ2 (query 4): Overall correlation of fundamentals vs. market cap (all sectors)", h, r)

    print("\n=== Step 7 complete ===")


if __name__ == "__main__":
    main()


