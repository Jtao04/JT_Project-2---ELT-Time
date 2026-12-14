import yfinance as yf

tickers = ["AAPL", "MSFT", "JPM", "XOM", "PFE", "BRK-B", "TSLA", "WMT", "NVDA", "KO"]

missing = []
for t in tickers:
    info = yf.Ticker(t).info
    sector = info.get("sector")
    mcap = info.get("marketCap")
    print(t, sector, mcap)
    if sector is None or mcap is None:
        missing.append(t)

print("Missing sector/marketCap:", missing)