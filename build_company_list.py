# build_company_list.py
import json
import time
import requests
import pandas as pd

# SEC requires a descriptive User-Agent identifying you — they will block generic/missing ones
HEADERS = {"User-Agent": "Jonathan Tao (jonathantao@example.com) - DS4300 class project"}

TICKERS = {
    # Semiconductors (DRAM-centric)
    "MU": "Semiconductors", "INTC": "Semiconductors", "NVDA": "Semiconductors",
    "AMD": "Semiconductors", "TXN": "Semiconductors", "WDC": "Semiconductors",
    # Natural Resources - Energy
    "XOM": "Energy", "CVX": "Energy", "COP": "Energy", "SLB": "Energy", "OXY": "Energy",
    # Natural Resources - Materials/Mining
    "FCX": "Materials", "NEM": "Materials", "NUE": "Materials", "LIN": "Materials", "SCCO": "Materials",
    # Financial Services
    "JPM": "Financial Services", "BAC": "Financial Services", "GS": "Financial Services",
    "BRK-B": "Financial Services", "MS": "Financial Services",
    # Healthcare
    "PFE": "Healthcare", "JNJ": "Healthcare", "UNH": "Healthcare", "MRK": "Healthcare", "ABBV": "Healthcare",
    # Consumer
    "WMT": "Consumer", "KO": "Consumer", "PG": "Consumer", "COST": "Consumer", "TSLA": "Consumer", "HD": "Consumer",
    # Industrials
    "BA": "Industrials", "CAT": "Industrials", "GE": "Industrials", "HON": "Industrials",
    # Technology (broad)
    "AAPL": "Technology", "MSFT": "Technology", "GOOGL": "Technology", "META": "Technology",
}

def fetch_bridge_file():
    url = "https://www.sec.gov/files/company_tickers.json"
    resp = requests.get(url, headers=HEADERS, timeout=30)
    resp.raise_for_status()
    data = resp.json()
    bridge = pd.DataFrame.from_dict(data, orient="index")
    bridge.columns = ["cik", "ticker", "title"]
    bridge["cik"] = bridge["cik"].astype(str).str.zfill(10)  # EDGAR wants 10-digit zero-padded CIKs
    return bridge

def main():
    bridge = fetch_bridge_file()
    rows = []
    missing = []
    for ticker, sector in TICKERS.items():
        match = bridge[bridge["ticker"] == ticker]
        if match.empty:
            missing.append(ticker)
            continue
        rows.append({
            "ticker": ticker,
            "cik": match.iloc[0]["cik"],
            "company_name": match.iloc[0]["title"],
            "sector": sector,
        })

    df = pd.DataFrame(rows)
    df.to_csv("data/company_list.csv", index=False)
    print(f"Wrote {len(df)} companies to data/company_list.csv")
    if missing:
        print("WARNING - tickers not found in bridge file:", missing)

if __name__ == "__main__":
    main()