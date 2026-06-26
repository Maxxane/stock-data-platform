import os
import json
import requests
import boto3
from datetime import datetime, timezone
from dotenv import load_dotenv

load_dotenv()

API_KEY = os.environ["ALPHA_VANTAGE_KEY"]
BUCKET = os.environ["S3_BUCKET"]
SYMBOL = "IBM"  # pick any ticker for now

def fetch_daily_prices(symbol: str) -> dict:
    url = "https://www.alphavantage.co/query"
    params = {
        "function": "TIME_SERIES_DAILY",
        "symbol": symbol,
        "apikey": API_KEY,
        "outputsize": "compact",
    }
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    data = response.json()
    if "Time Series (Daily)" not in data:
        raise ValueError(f"Unexpected API response: {data}")
    return data

def upload_to_s3(data: dict, symbol: str) -> str:
    s3 = boto3.client("s3")
    timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H-%M-%S")
    key = f"raw/stocks/symbol={symbol}/{timestamp}.json"
    s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=json.dumps(data),
        ContentType="application/json",
    )
    return key

if __name__ == "__main__":
    raw_data = fetch_daily_prices(SYMBOL)
    s3_key = upload_to_s3(raw_data, SYMBOL)
    print(f"Uploaded to s3://{BUCKET}/{s3_key}")