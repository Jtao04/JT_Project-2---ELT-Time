import os
# extract_edgar_to_s3.py
from pymongo import MongoClient
from s3_utils import get_s3_client, write_json_to_s3, write_manifest, today_str

client = MongoClient(f"mongodb://{os.environ.get('MONGO_HOST', 'localhost')}:27017")
db = client["project2_raw"]

BASELINE_COUNTS = {"edgar_companyfacts": 40}

def main():
    s3 = get_s3_client()
    date_str = today_str()

    docs = list(db["edgar_companyfacts"].find({}))
    for d in docs:
        d["_id"] = str(d["_id"])  # ObjectId isn't JSON-serializable by default

    key = f"raw/edgar_companyfacts/{date_str}/companyfacts.json"
    write_json_to_s3(s3, key, docs)
    print(f"Wrote {len(docs)} documents to s3://project2-raw/{key}")

    write_manifest(
        s3,
        dataset_name="edgar_companyfacts",
        source_system="MongoDB (project2_raw.edgar_companyfacts)",
        files=[key],
        row_counts={"edgar_companyfacts": len(docs)},
        baseline_counts=BASELINE_COUNTS,
    )

if __name__ == "__main__":
    main()