# download_raw_json.py
from s3_utils import get_s3_client, today_str

s3 = get_s3_client()
BUCKET = "project2-raw"
DATE = today_str()

files = {
    f"raw/edgar_companyfacts/{DATE}/companyfacts.json": "/tmp/companyfacts.json",
    f"raw/yfinance/{DATE}/yfinance_info.json": "/tmp/yfinance_info.json",
    f"raw/yfinance/{DATE}/yfinance_prices.json": "/tmp/yfinance_prices.json",
}

for key, local_path in files.items():
    s3.download_file(BUCKET, key, local_path)
    print(f"Downloaded {key} -> {local_path}")