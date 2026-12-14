import os
# extract_sec_to_s3.py
import pandas as pd
from sqlalchemy import create_engine
from s3_utils import get_s3_client, write_file_to_s3, write_manifest, today_str

engine = create_engine(f"postgresql+psycopg2://project2:project2pass@{os.environ.get('PG_HOST', 'localhost')}:5432/sec_data")

TABLES = ["sub", "num", "tag", "pre"]

# From Step 2's recorded baseline counts
BASELINE_COUNTS = {
    "sub": 6516,
    "num": 3905397,
    "tag": 87871,
    "pre": 731170,
}

def main():
    s3 = get_s3_client()
    row_counts = {}
    files = []
    date_str = today_str()

    for table in TABLES:
        df = pd.read_sql_table(table, engine)
        row_counts[table] = len(df)

        local_path = f"/tmp/{table}.csv"
        df.to_csv(local_path, index=False)

        key = f"raw/sec/{date_str}/{table}.csv"
        write_file_to_s3(s3, key, local_path)
        files.append(key)
        print(f"{table}: wrote {len(df)} rows to s3://project2-raw/{key}")

    write_manifest(
        s3,
        dataset_name="sec",
        source_system="PostgreSQL (sec_data database)",
        files=files,
        row_counts=row_counts,
        baseline_counts=BASELINE_COUNTS,
    )

if __name__ == "__main__":
    main()