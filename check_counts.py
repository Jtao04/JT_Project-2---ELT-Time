import os
from pymongo import MongoClient

client = MongoClient(f"mongodb://{os.environ.get('MONGO_HOST', 'localhost')}:27017")
db = client["project2_raw"]

print("edgar_companyfacts:", db["edgar_companyfacts"].count_documents({}))
print("yfinance_info:", db["yfinance_info"].count_documents({}))
print("yfinance_prices:", db["yfinance_prices"].count_documents({}))