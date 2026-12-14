from s3_utils import get_s3_client

s3 = get_s3_client()
BUCKET = "project2-raw"

files = {
    "raw/edgar_companyfacts/2026-12-13/companyfacts.json": "/tmp/companyfacts.json",
    "raw/yfinance/2026-12-13/yfinance_info.json": "/tmp/yfinance_info.json",
    "raw/yfinance/2026-12-13/yfinance_prices.json": "/tmp/yfinance_prices.json",
}

for key, local_path in files.items():
    s3.download_file(BUCKET, key, local_path)
    print(f"Downloaded {key} -> {local_path}")