import os
# load_yfinance.py
import time
import pandas as pd
import yfinance as yf
from pymongo import MongoClient

client = MongoClient(f"mongodb://{os.environ.get('MONGO_HOST', 'localhost')}:27017")
db = client["project2_raw"]
info_coll = db["yfinance_info"]
prices_coll = db["yfinance_prices"]

def main():
    companies = pd.read_csv("data/company_list.csv")
    errors = []

    for _, row in companies.iterrows():
        ticker = row["ticker"]
        try:
            t = yf.Ticker(ticker)

            info = t.info
            info_doc = {
                "ticker": ticker,
                "cik": row["cik"],
                "sector": info.get("sector"),
                "industry": info.get("industry"),
                "marketCap": info.get("marketCap"),
                "longName": info.get("longName"),
                "pulled_at": pd.Timestamp.utcnow().isoformat(),
            }
            info_coll.replace_one({"ticker": ticker}, info_doc, upsert=True)

            hist = t.history(period="2y")
            hist = hist.reset_index()
            hist["ticker"] = ticker
            price_docs = hist.to_dict("records")
            if price_docs:
                prices_coll.delete_many({"ticker": ticker})  # avoid duplicate inserts on rerun
                prices_coll.insert_many(price_docs)

            print(f"{ticker}: loaded info + {len(price_docs)} price rows")

        except Exception as e:
            print(f"{ticker}: ERROR {e}")
            errors.append(ticker)

        time.sleep(0.5)  # don't hammer the API

    print("\nDone. Errors:", errors if errors else "none")

if __name__ == "__main__":
    main()