# s3_utils.py
import os
import json
import boto3
from datetime import date, datetime

ENDPOINT_URL = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:4566")
BUCKET = "project2-raw"

def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT_URL,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="us-east-1",
    )

def today_str():
    return date.today().isoformat()  # e.g. "2026-12-12"

def write_json_to_s3(s3, key, data):
    body = json.dumps(data, default=str).encode("utf-8")
    s3.put_object(Bucket=BUCKET, Key=key, Body=body)

def write_file_to_s3(s3, key, local_path):
    s3.upload_file(local_path, BUCKET, key)

def write_manifest(s3, dataset_name, source_system, files, row_counts, baseline_counts):
    manifest = {
        "dataset": dataset_name,
        "source_system": source_system,
        "extract_time_utc": datetime.utcnow().isoformat(),
        "files": files,
        "row_counts": row_counts,
        "baseline_counts": baseline_counts,
        "counts_match_baseline": row_counts == baseline_counts,
    }
    key = f"raw/{dataset_name}/{today_str()}/manifest.json"
    write_json_to_s3(s3, key, manifest)
    print(f"Manifest written to s3://{BUCKET}/{key}")
    if not manifest["counts_match_baseline"]:
        print(f"WARNING: counts do not match baseline for {dataset_name}!")
        print(f"  extracted: {row_counts}")
        print(f"  baseline:  {baseline_counts}")
    return manifest