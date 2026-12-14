import os
# load_edgar_companyfacts.py
import time
import pandas as pd
import requests
from pymongo import MongoClient

HEADERS = {"User-Agent": "Jonathan Tao (jonathantao@example.com) - DS4300 class project"}

client = MongoClient(f"mongodb://{os.environ.get('MONGO_HOST', 'localhost')}:27017")
db = client["project2_raw"]
coll = db["edgar_companyfacts"]

def main():
    companies = pd.read_csv("data/company_list.csv", dtype={"cik": str})
    errors = []

    for _, row in companies.iterrows():
        cik = row["cik"]
        ticker = row["ticker"]
        url = f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"
        try:
            resp = requests.get(url, headers=HEADERS, timeout=30)
            resp.raise_for_status()
            doc = resp.json()
            doc["_ticker"] = ticker  # tag for easier lookup later
            coll.replace_one({"cik": doc.get("cik")}, doc, upsert=True)
            print(f"{ticker} (CIK {cik}): loaded")
        except Exception as e:
            print(f"{ticker} (CIK {cik}): ERROR {e}")
            errors.append(ticker)

        time.sleep(0.3)  # SEC asks you not to spam their endpoints

    print("\nDone. Errors:", errors if errors else "none")

if __name__ == "__main__":
    main()