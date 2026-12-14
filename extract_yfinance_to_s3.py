import os
# extract_yfinance_to_s3.py
from pymongo import MongoClient
from s3_utils import get_s3_client, write_json_to_s3, write_manifest, today_str

client = MongoClient(f"mongodb://{os.environ.get('MONGO_HOST', 'localhost')}:27017")
db = client["project2_raw"]

BASELINE_COUNTS = {
    "yfinance_info": 40,
    "yfinance_prices": 20040,
}

def main():
    s3 = get_s3_client()
    date_str = today_str()
    files = []
    row_counts = {}

    for collection_name in ["yfinance_info", "yfinance_prices"]:
        docs = list(db[collection_name].find({}))
        for d in docs:
            d["_id"] = str(d["_id"])

        row_counts[collection_name] = len(docs)
        key = f"raw/yfinance/{date_str}/{collection_name}.json"
        write_json_to_s3(s3, key, docs)
        files.append(key)
        print(f"{collection_name}: wrote {len(docs)} documents to s3://project2-raw/{key}")

    write_manifest(
        s3,
        dataset_name="yfinance",
        source_system="MongoDB (project2_raw.yfinance_info, project2_raw.yfinance_prices)",
        files=files,
        row_counts=row_counts,
        baseline_counts=BASELINE_COUNTS,
    )

if __name__ == "__main__":
    main()