import os
# load_sec_financials.py
import pandas as pd
from sqlalchemy import create_engine

# adjust this path to wherever you unzipped the quarterly SEC data
DATA_DIR = "2026q3"

engine = create_engine(f"postgresql+psycopg2://project2:project2pass@{os.environ.get('PG_HOST', 'localhost')}:5432/sec_data")

TABLES = {
    "sub": "sub.txt",
    "num": "num.txt",
    "tag": "tag.txt",
    "pre": "pre.txt",
}

def main():
    for table_name, filename in TABLES.items():
        path = f"{DATA_DIR}/{filename}"
        df = pd.read_csv(path, sep="\t", low_memory=False)
        df.to_sql(table_name, engine, if_exists="replace", index=False)
        print(f"{table_name}: loaded {len(df)} rows into Postgres")

if __name__ == "__main__":
    main()